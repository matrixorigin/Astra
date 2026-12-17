use crate::cli::stream::streaming_md;
use crate::cli::tool_result_status::{
    tool_result_status_icon, tool_result_status_is_failure, tool_result_status_is_skipped,
};
use crate::cli::{chat_stream, session::session_runtime, terminal_region, theme};
use astra_runtime::turn::chat_turn_budget_pressure::budget_pressure_for_input_estimate;
use astra_services::session_journal::{JournalEvent, ToolCallDisposition};
use astra_turn_core::chat_turn_sse_dispatch::{
    ChatTurnSseAccum, EdgeApprovalRequest, SseRenderEffect, dispatch_chat_turn_sse_event_block,
};
use astra_turn_core::orchestration::agent_result_wire::{
    AgentFanoutControlExecutionFact, AgentFanoutControlReceiptKind,
};
use astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity;
use astra_turn_core::sse_stream_host::{
    EdgeApprovalResult, EdgeToolExecResult, NoopSseStreamHost, ScopedEdgeToolExecResult,
    SseEdgeWork, SseStreamHost, SseStreamObserver, ToolBatchRequest,
    consume_sse_stream_cancellable, stream_idle_timeout,
};
use astra_turn_core::tool_policy::is_tool_concurrency_safe;
use crossterm::{cursor, execute, style::Stylize, terminal};
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use serde_json::{Map, Value};
use std::future::Future;
use std::io::{self, IsTerminal};
use std::ops::{Deref, DerefMut};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

const DEFAULT_TOOL_OUTPUT_EVENT_LIMIT: usize = 5_000;
const STRUCTURED_WORK_OUTPUT_EVENT_LIMIT_BYTES: usize = 64_000;
/// Keep room in the per-turn observer queue for terminal lifecycle facts.
/// High-volume observations are sampled before this reserve is consumed so a
/// publication never has to wait behind a stalled interactive renderer.
const RELIABLE_STREAM_EVENT_RESERVE: usize = 2;
const STREAM_OBSERVER_SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Clone, Copy)]
#[repr(u8)]
enum StreamObserverFailure {
    Backpressure = 1,
    Closed = 2,
}

impl StreamObserverFailure {
    fn from_raw(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Backpressure),
            2 => Some(Self::Closed),
            _ => None,
        }
    }

    fn code(self) -> &'static str {
        match self {
            Self::Backpressure => "stream_observer_backpressure",
            Self::Closed => "stream_observer_closed",
        }
    }
}

fn approval_unavailable_tool_output(reason: &str) -> String {
    let (redacted, _) =
        astra_text_utils::credential_redaction::redact_credentials_for_display(reason);
    let reason = astra_text_utils::str_preview::truncate_line(&redacted, 240);
    format!(
        "Operation not executed: {reason}. Approval is unavailable in this execution context. Use an operation within the permitted scope, or report this blocker to the parent/user."
    )
}

fn rejected_tool_result_fields() -> Map<String, Value> {
    let mut fields = Map::new();
    astra_tools::execution_outcome::insert_not_executed_fact(&mut fields);
    fields
}

pub(crate) fn agent_control_action(args: &Value) -> Option<&str> {
    args.get("action")
        .and_then(Value::as_str)
        .and_then(|action| matches!(action, "spawn" | "get_result").then_some(action))
}

pub(crate) fn agent_control_label(args: &Value, fallback: String) -> String {
    args.get("name")
        .and_then(Value::as_str)
        .or_else(|| args.get("agent_id").and_then(Value::as_str))
        .or_else(|| args.get("description").and_then(Value::as_str))
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(fallback)
}

pub(crate) fn agent_id_from_args(args: &Value) -> Option<String> {
    args.get("agent_id")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn agent_fanout_slot_from_args(args: &Value) -> Option<AgentFanoutSlotIdentity> {
    let group_id = args.get("fanout_group_id")?.as_str()?;
    let target_count = usize::try_from(args.get("fanout_target_count")?.as_u64()?).ok()?;
    let slot_index = usize::try_from(args.get("fanout_slot_index")?.as_u64()?).ok()?;
    let slot_id = args
        .get("fanout_slot_id")
        .and_then(Value::as_str)
        .map(str::to_string);
    AgentFanoutSlotIdentity::new(group_id, target_count, slot_index, slot_id).ok()
}

fn agent_fanout_title_from_args(args: &Value) -> Option<String> {
    args.get("fanout_group_title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|title| !title.is_empty())
        .map(str::to_string)
}

pub(crate) fn agent_id_from_output(output: &str) -> Option<String> {
    serde_json::from_str::<Value>(output)
        .ok()
        .and_then(|value| {
            value
                .get("agent_id")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
}

/// A fanout completion requires a typed control receipt. Transport delivery
/// alone is not terminal evidence; Server owns execution settlement and emits
/// the authoritative result. Ordinary tools and usable fanout receipts remain
/// immediate display evidence.
fn tool_completion_is_authoritative(tool: &str, output: &str) -> bool {
    tool != "agent_fanout"
        || astra_turn_core::orchestration::agent_result_wire::agent_fanout_control_result_is_usable(
            output,
        )
}

fn tool_result_execution_fact(
    fields: Option<&Map<String, Value>>,
) -> Option<AgentFanoutControlExecutionFact> {
    let fields = fields?;
    match fields.get("executed") {
        Some(Value::Bool(false)) => Some(AgentFanoutControlExecutionFact::NotExecuted),
        Some(Value::Bool(true)) => Some(AgentFanoutControlExecutionFact::Executed),
        Some(Value::Null) => Some(AgentFanoutControlExecutionFact::Unknown),
        Some(_) => None,
        None => match fields.get("execution_fact").and_then(Value::as_str) {
            Some("not_executed") => Some(AgentFanoutControlExecutionFact::NotExecuted),
            Some("executed") => Some(AgentFanoutControlExecutionFact::Executed),
            Some("unknown") => Some(AgentFanoutControlExecutionFact::Unknown),
            _ => None,
        },
    }
}

fn tool_completion_is_authoritative_with_fields(
    tool: &str,
    output: &str,
    fields: Option<&Map<String, Value>>,
) -> bool {
    if tool != "agent_fanout" {
        return true;
    }
    match tool_result_execution_fact(fields) {
        Some(
            AgentFanoutControlExecutionFact::NotExecuted | AgentFanoutControlExecutionFact::Unknown,
        ) => true,
        // A positive execution fact is not itself the fanout completion
        // receipt. The accepted group identity is still required before the
        // edge lane can paint a terminal card.
        Some(AgentFanoutControlExecutionFact::Executed) => matches!(
            astra_turn_core::orchestration::agent_result_wire::agent_fanout_control_receipt_kind(
                output
            ),
            Some(AgentFanoutControlReceiptKind::Group)
        ),
        None => tool_completion_is_authoritative(tool, output),
    }
}

/// Read the canonical execution fact from the tool-call envelope. The server
/// projects the same field from its structured result, so a transport layer
/// cannot turn a definitive pre-admission rejection into a receipt-less
/// launch. `None` means the producer supplied no fact and keeps the existing
/// conservative registry-reconciliation path.
fn server_tool_execution_fact(event: &Value) -> Option<AgentFanoutControlExecutionFact> {
    let value = event.get("executed")?;
    match value {
        Value::Bool(false) => Some(AgentFanoutControlExecutionFact::NotExecuted),
        Value::Bool(true) => Some(AgentFanoutControlExecutionFact::Executed),
        Value::Null => Some(AgentFanoutControlExecutionFact::Unknown),
        _ => None,
    }
}

fn server_tool_terminal_execution_fact(
    event: &Value,
    tool: &str,
    output: &str,
) -> Option<AgentFanoutControlExecutionFact> {
    server_tool_execution_fact(event).or_else(|| {
        if tool == "agent_fanout" {
            astra_turn_core::orchestration::agent_result_wire::agent_fanout_control_execution_fact(
                output,
            )
        } else {
            None
        }
    })
}

pub(crate) fn server_tool_completion_is_authoritative(
    event: &Value,
    tool: &str,
    output: &str,
) -> Result<bool, String> {
    if tool != "agent_fanout" {
        return Ok(true);
    }
    let envelope_fact = server_tool_execution_fact(event);
    let body_fact =
        astra_turn_core::orchestration::agent_result_wire::agent_fanout_control_execution_fact(
            output,
        );
    let body_kind =
        astra_turn_core::orchestration::agent_result_wire::agent_fanout_control_receipt_kind(
            output,
        );
    let disposition = event
        .get("disposition")
        .map(|value| serde_json::from_value::<ToolCallDisposition>(value.clone()))
        .transpose()
        .map_err(|_| "server tool event carried an invalid disposition".to_string())?;
    let reused = disposition == Some(ToolCallDisposition::Reused);
    if reused
        && matches!(
            envelope_fact,
            Some(
                AgentFanoutControlExecutionFact::Executed
                    | AgentFanoutControlExecutionFact::Unknown
            )
        )
    {
        return Err("reused server tool result claimed current execution".to_string());
    }
    if let (Some(envelope_fact), Some(body_fact)) = (envelope_fact, body_fact)
        && !reused
        && envelope_fact != body_fact
    {
        return Err("server tool event carried contradictory execution facts".to_string());
    }
    // Reuse describes this call; its output can describe a previous call or
    // contain only a display preview. No new execution needs reconciliation.
    if reused {
        return Ok(true);
    }
    match envelope_fact.or(body_fact) {
        // A definitive pre-admission rejection has no child lifecycle to
        // reconcile. An explicit unknown is also terminal, but must never be
        // replayed automatically because execution may have begun elsewhere.
        Some(
            AgentFanoutControlExecutionFact::NotExecuted | AgentFanoutControlExecutionFact::Unknown,
        ) => Ok(true),
        // An executed call still needs the fanout group receipt; otherwise a
        // missing/flattened response could hide already-created children.
        Some(AgentFanoutControlExecutionFact::Executed) => Ok(matches!(
            body_kind,
            Some(AgentFanoutControlReceiptKind::Group)
        )),
        None => Ok(tool_completion_is_authoritative(tool, output)),
    }
}

pub(crate) fn tool_output_event_text(_tool: &str, output: &str) -> String {
    let parsed = serde_json::from_str::<Value>(output).ok();
    let task_board_update = parsed
        .as_ref()
        .and_then(|value| value.get("task_board_update"));
    let observation = parsed
        .as_ref()
        .and_then(|value| value.get(astra_core::work_unit::WORK_UNIT_OBSERVATION_FIELD))
        .and_then(|value| {
            serde_json::from_value::<astra_core::work_unit::WorkUnitObservation>(value.clone()).ok()
        })
        .filter(astra_core::work_unit::WorkUnitObservation::is_valid);
    // Lifecycle receipts are a typed event-plane contract. Tool outputs can
    // also contain a full worker brief for the model, which must not force
    // the interactive projection to carry that large payload. Preserve the
    // receipt in a compact valid-JSON envelope; downstream consumers validate
    // its version and schema before acting on it.
    if let (Some(parsed), Some(task_board_update)) = (parsed.as_ref(), task_board_update) {
        if output.len() <= DEFAULT_TOOL_OUTPUT_EVENT_LIMIT {
            return output.to_string();
        }
        let compact = serde_json::json!({
            "status": parsed.get("status").cloned().unwrap_or(Value::Null),
            "agent_id": parsed.get("agent_id").cloned().unwrap_or(Value::Null),
            "run_id": parsed.get("run_id").cloned().unwrap_or(Value::Null),
            "task_board_update": task_board_update,
            "output_truncated": true,
            "output_bytes": output.len(),
        })
        .to_string();
        if compact.len() <= STRUCTURED_WORK_OUTPUT_EVENT_LIMIT_BYTES {
            return compact;
        }
        // An invalid or unexpectedly huge receipt must not turn the event
        // queue into an unbounded payload channel. The canonical observer can
        // still reconcile durable graph truth; omit only this opportunistic
        // immediate projection.
        return serde_json::json!({
            "status": parsed.get("status").cloned().unwrap_or(Value::Null),
            "agent_id": parsed.get("agent_id").cloned().unwrap_or(Value::Null),
            "run_id": parsed.get("run_id").cloned().unwrap_or(Value::Null),
            "task_board_update_omitted": "oversized",
            "output_truncated": true,
            "output_bytes": output.len(),
        })
        .to_string();
    }
    if let (Some(parsed), Some(observation)) = (parsed.as_ref(), observation) {
        if output.len() <= STRUCTURED_WORK_OUTPUT_EVENT_LIMIT_BYTES {
            return output.to_string();
        }
        // Preserve lifecycle truth as valid JSON even when display payload is
        // too large. Keep the bounded control-plane identity alongside the
        // generic Work observation; dropping `group_id`/slot identities while
        // retaining only status makes an accepted fanout impossible to open
        // or control from the UI. Large deliverables remain omitted.
        let mut compact = Map::from_iter([
            (
                "status".to_string(),
                parsed.get("status").cloned().unwrap_or(Value::Null),
            ),
            (
                "agent_id".to_string(),
                parsed.get("agent_id").cloned().unwrap_or(Value::Null),
            ),
            (
                "run_id".to_string(),
                parsed.get("run_id").cloned().unwrap_or(Value::Null),
            ),
            ("work_unit_observation".to_string(), observation.to_value()),
            ("output_truncated".to_string(), Value::Bool(true)),
            ("output_bytes".to_string(), Value::from(output.len())),
        ]);
        for key in [
            "group_id",
            "title",
            "target_count",
            "transcript_location",
            "parent_run_id",
            "fanout",
        ] {
            if let Some(value) = parsed.get(key) {
                compact.insert(key.to_string(), value.clone());
            }
        }
        for key in ["agents", "results"] {
            if let Some(slots) = parsed.get(key).and_then(Value::as_array) {
                let identities = slots
                    .iter()
                    .map(|slot| {
                        let mut identity = Map::new();
                        for field in [
                            "id",
                            "slot_index",
                            "agent_id",
                            "run_id",
                            "status",
                            "transcript_location",
                        ] {
                            if let Some(value) = slot.get(field) {
                                identity.insert(field.to_string(), value.clone());
                            }
                        }
                        if !identity.contains_key("status") {
                            if let Some(status) = slot.pointer("/result/status") {
                                identity.insert("status".to_string(), status.clone());
                            }
                        }
                        Value::Object(identity)
                    })
                    .collect();
                compact.insert(key.to_string(), Value::Array(identities));
            }
        }
        let mut rendered = Value::Object(compact.clone()).to_string();
        if rendered.len() > STRUCTURED_WORK_OUTPUT_EVENT_LIMIT_BYTES {
            compact.remove("agents");
            compact.remove("results");
            compact.remove("fanout");
            compact.insert(
                "control_membership_omitted".to_string(),
                Value::String("oversized".to_string()),
            );
            rendered = Value::Object(compact).to_string();
        }
        if rendered.len() > STRUCTURED_WORK_OUTPUT_EVENT_LIMIT_BYTES {
            // Observation extensions and externally supplied identifiers are
            // not trusted to stay small. Keep a bounded, typed correlation
            // envelope instead of allowing one tenant's receipt to occupy an
            // unbounded share of the ordered UI queue.
            let bounded_text = |key: &str| {
                parsed
                    .get(key)
                    .and_then(Value::as_str)
                    .filter(|value| value.len() <= 1024)
                    .map(str::to_string)
            };
            rendered = serde_json::json!({
                "status": bounded_text("status"),
                "group_id": bounded_text("group_id"),
                "agent_id": bounded_text("agent_id"),
                "run_id": bounded_text("run_id"),
                "lifecycle_observation_omitted": "oversized",
                "output_truncated": true,
                "output_bytes": output.len(),
            })
            .to_string();
        }
        return rendered;
    }
    output
        .chars()
        .take(DEFAULT_TOOL_OUTPUT_EVENT_LIMIT)
        .collect()
}

/// Extract a server-authored task-board projection from an accepted SSE
/// event. The payload is validated at the TUI projection boundary; this
/// transport step only recognizes the versioned event envelope.
pub(crate) fn work_task_board_update_from_server_event(event: &Value) -> Option<Value> {
    (event.get("type").and_then(Value::as_str)
        == Some(astra_server_types::WORK_TASK_BOARD_UPDATE_EVENT_TYPE))
    .then(|| event.get("task_board_update").cloned())
    .flatten()
}

/// Decode the canonical Explain Analyze wire event. The envelope's `type`
/// discriminator is removed before closed-schema decoding so it cannot be
/// mistaken for an extension field on [`astra_turn_types::ExplainAnalyzeEventV1`].
fn explain_analyze_event_from_server_event(
    event: &Value,
) -> Result<astra_turn_types::ExplainAnalyzeEventV1, String> {
    astra_turn_types::decode_explain_analyze_wire(event).map_err(str::to_string)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ServerToolRouteOwner {
    Server,
    Client,
}

#[derive(Clone, Debug)]
struct ServerToolCallState {
    name: String,
    args: Value,
    render_index: Option<usize>,
    parent_tool_use_id: Option<String>,
    owner: ServerToolRouteOwner,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ServerToolTerminalFingerprint {
    status: String,
    output: String,
    execution_fact: Option<AgentFanoutControlExecutionFact>,
    disposition: Option<Value>,
}

fn completed_server_tool_start_conflicts(
    completed: &ServerToolCallState,
    name: &str,
    args: &Value,
    parent_tool_use_id: Option<&str>,
) -> bool {
    completed.name != name
        || (server_tool_args_are_informative(&completed.args)
            && server_tool_args_are_informative(args)
            && completed.args != *args)
        || completed
            .parent_tool_use_id
            .as_deref()
            .is_some_and(|parent| {
                parent_tool_use_id.is_some_and(|replayed_parent| replayed_parent != parent)
            })
}

fn unresolved_server_tool_call_ids(
    calls: &std::collections::HashMap<String, ServerToolCallState>,
) -> Vec<String> {
    let mut ids = calls.keys().cloned().collect::<Vec<_>>();
    ids.sort();
    ids.truncate(16);
    ids
}

fn server_tool_event_owner(event: &Value) -> Result<Option<ServerToolRouteOwner>, String> {
    // Provenance is a contract for the canonical tool lifecycle/routing
    // envelope only.  Other server events may legitimately carry their own
    // `transport` or `executor` metadata and must not be rejected by the tool
    // renderer's closed-world route vocabulary.
    if !server_tool_event_requires_provenance(event) {
        return Ok(None);
    }
    let transport = event
        .get("transport")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let executor_kind = event
        .pointer("/executor/kind")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let transport_owner = transport
        .map(|value| match value {
            "edge_ws" | "edge_ledger" => Ok(ServerToolRouteOwner::Client),
            "server_local" | "mcp_http" | "gateway_relay" | "sandbox_resident_agent" => {
                Ok(ServerToolRouteOwner::Server)
            }
            other => Err(format!(
                "server tool event carried unknown execution transport `{other}`"
            )),
        })
        .transpose()?;
    let executor_owner = executor_kind
        .map(|value| match value {
            "edge_agent" => Ok(ServerToolRouteOwner::Client),
            "server_local" | "orchestrator_managed" | "thin_client" | "mcp" => {
                Ok(ServerToolRouteOwner::Server)
            }
            other => Err(format!(
                "server tool event carried unknown executor kind `{other}`"
            )),
        })
        .transpose()?;
    if let (Some(transport_owner), Some(executor_owner)) = (transport_owner, executor_owner)
        && transport_owner != executor_owner
    {
        return Err(
            "server tool event carried contradictory client/server execution provenance"
                .to_string(),
        );
    }
    Ok(transport_owner.or(executor_owner))
}

fn server_tool_event_requires_provenance(event: &Value) -> bool {
    matches!(
        event.get("type").and_then(Value::as_str),
        Some(
            "tool_call"
                | "tool_call_start"
                | "tool_call_end"
                | "tool_routing_decision"
                | "tool_transport_started"
                | "tool_transport_completed"
                | "tool_transport_failed"
        )
    )
}

fn server_tool_event_is_client_owned(event: &Value) -> bool {
    matches!(
        server_tool_event_owner(event),
        Ok(Some(ServerToolRouteOwner::Client))
    )
}

/// A generic `tool_call` is emitted both when the model requests a tool and
/// when the server has admitted that request to an execution route.  Only the
/// latter is safe to project into the terminal: the former is not evidence
/// that a tool ran and would otherwise double-render Edge calls.  The server
/// route boundary always supplies at least one of these binding fields.
fn server_tool_event_has_authoritative_route(event: &Value) -> bool {
    server_tool_event_owner(event).ok().flatten().is_some()
}

fn server_tool_event_is_execution_evidence(event: &Value) -> bool {
    matches!(
        event.get("type").and_then(Value::as_str),
        Some(
            "tool_transport_started"
                | "tool_transport_completed"
                | "tool_transport_failed"
                | "tool_call_end"
        )
    )
}

pub(crate) fn server_tool_start_fields(event: &Value) -> Option<(Option<String>, String, Value)> {
    let nested = event.get("tool_call").and_then(Value::as_object);
    let function = nested
        .and_then(|call| call.get("function"))
        .and_then(Value::as_object);
    let name = function
        .and_then(|function| function.get("name"))
        .or_else(|| nested.and_then(|call| call.get("name")))
        .or_else(|| event.get("tool_name"))
        .or_else(|| event.get("tool"))
        .or_else(|| event.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToString::to_string)?;
    let id = nested
        .and_then(|call| call.get("id").or_else(|| call.get("call_id")))
        .or_else(|| event.get("call_id"))
        .or_else(|| event.get("tool_call_id"))
        .or_else(|| event.get("tool_use_id"))
        .or_else(|| event.get("id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(ToString::to_string);
    let raw_args = function
        .and_then(|function| function.get("arguments"))
        .or_else(|| nested.and_then(|call| call.get("arguments")))
        .or_else(|| event.get("arguments"))
        .or_else(|| event.get("args"))
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let args = match raw_args {
        Value::String(raw) => serde_json::from_str(&raw).unwrap_or(Value::String(raw)),
        other => other,
    };
    Some((id, name, args))
}

fn server_tool_args_are_informative(args: &Value) -> bool {
    match args {
        Value::Null => false,
        Value::String(value) => !value.trim().is_empty(),
        Value::Array(values) => !values.is_empty(),
        Value::Object(values) => !values.is_empty(),
        Value::Bool(_) | Value::Number(_) => true,
    }
}

fn server_tool_completion_status(event: &Value) -> String {
    if let Some(status) = event.get("status").and_then(Value::as_str) {
        return match status.trim().to_ascii_lowercase().as_str() {
            "ok" | "success" | "completed" => "completed".to_string(),
            "skipped" => "skipped".to_string(),
            "rejected" => "rejected".to_string(),
            _ => "failed".to_string(),
        };
    }
    if event.get("success").and_then(Value::as_bool) == Some(true) {
        "completed".to_string()
    } else {
        "failed".to_string()
    }
}

fn normalized_fanout_start_status(event: &Value, output: &str) -> String {
    match astra_turn_core::orchestration::agent_result_wire::agent_fanout_control_receipt_kind(
        output,
    ) {
        Some(AgentFanoutControlReceiptKind::Group) => "completed".to_string(),
        Some(
            AgentFanoutControlReceiptKind::RejectedBeforeAcceptance
            | AgentFanoutControlReceiptKind::ExecutionUnknown,
        )
        | None => server_tool_completion_status(event),
    }
}

pub(crate) fn server_tool_completion_output(event: &Value) -> String {
    // Some transport projections reserve `output` but leave it null while
    // carrying the canonical receipt in `result`. Presence is not evidence:
    // select the first meaningful payload so a null compatibility field
    // cannot hide a typed control-plane receipt.
    for value in [event.get("output"), event.get("error"), event.get("result")]
        .into_iter()
        .flatten()
        .filter(|value| !value.is_null())
    {
        if let Some(output) = value.as_str() {
            if output.trim().is_empty() {
                continue;
            }
            return output.to_string();
        }
        if let Some(output) = value.get("output").and_then(Value::as_str)
            && !output.trim().is_empty()
        {
            return output.to_string();
        }
        return serde_json::to_string(value).unwrap_or_default();
    }
    String::new()
}

fn server_tool_completion_id(event: &Value) -> Option<String> {
    event
        .get("call_id")
        .or_else(|| event.get("tool_call_id"))
        .or_else(|| event.get("tool_use_id"))
        .or_else(|| event.get("id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(ToString::to_string)
}

pub(crate) fn normalized_server_tool_completion_status(
    tool: &str,
    args: &Value,
    event: &Value,
    output: &str,
) -> String {
    if tool == "agent_fanout" && args["action"] == "start" {
        // The launch can succeed while the group it created is still running.
        normalized_fanout_start_status(event, output)
    } else {
        server_tool_completion_status(event)
    }
}

// CLI formatting utilities
use crate::cli::cli_config::cli_formatting::{
    colorize_diff_summary, compact_unified_diff_preview, extract_cli_diff_block, format_byte_size,
    format_duration_suffix, truncate_line,
};

// Effects module types
use crate::cli::effects::{
    ThinkingSpinnerKind, ToolRegionState, ToolStdoutLineAnim, thinking_viewport_rows,
};

fn approval_stale_revalidation_target(tool: &str, args: &Value) -> Option<PathBuf> {
    if !matches!(tool, "write_file" | "str_replace" | "edit_file") {
        return None;
    }
    args.get("path").and_then(|v| v.as_str()).map(PathBuf::from)
}

fn describe_stale_check(check: &astra_turn_core::approval_base_digest::StaleCheck) -> String {
    use astra_turn_core::approval_base_digest::StaleCheck;
    match check {
        StaleCheck::Fresh | StaleCheck::StillAbsent => "unchanged".to_string(),
        StaleCheck::Stale { previous, current } => format!(
            "changed from {} to {}",
            previous.short_display(),
            current.short_display()
        ),
        StaleCheck::FileGone { previous } => format!(
            "was removed after approval (previous {})",
            previous.short_display()
        ),
        StaleCheck::AppearedSinceEnqueue { current } => {
            format!("appeared after approval with {}", current.short_display())
        }
    }
}

fn approval_stale_revalidation_error(
    tool: &str,
    path: &Path,
    previous: Option<astra_turn_core::approval_base_digest::BaseDigest>,
) -> Option<String> {
    match astra_turn_core::approval_base_digest::stale_check(path, previous) {
        Ok(check) if check.is_fresh() => None,
        Ok(check) => Some(format!(
            "Approval expired for {tool} on {}: file {}. Please review and approve the new file state.",
            path.display(),
            describe_stale_check(&check)
        )),
        Err(e) => Some(format!(
            "Approval revalidation failed for {tool} on {}: {e}",
            path.display()
        )),
    }
}

fn approval_batch_group_key(
    tool: &str,
    args: &Value,
    risk_tags: &[astra_turn_core::permission::engine::RiskTag],
) -> astra_turn_core::approval_batch_group::ApprovalBatchGroupKey {
    let side_effect_label =
        match astra_turn_core::cloud_approval_policy::cloud_gated_tool_kind_with_args(
            tool,
            Some(args),
        ) {
            Some(astra_turn_core::cloud_approval_policy::CloudGatedToolKind::Execute) => "Execute",
            Some(astra_turn_core::cloud_approval_policy::CloudGatedToolKind::Write) => "Write",
            _ => "Other",
        };
    astra_turn_core::approval_batch_group::ApprovalBatchGroupKey::new(
        tool.to_string(),
        side_effect_label,
        risk_tags.iter().map(|tag| format!("{tag:?}")),
        uuid::Uuid::nil(),
    )
}

fn approval_args_from_cloud_detail(tool: &str, detail: Option<&str>) -> Value {
    match (
        astra_turn_core::cloud_approval_policy::cloud_gated_tool_kind(tool),
        detail,
    ) {
        (Some(astra_turn_core::cloud_approval_policy::CloudGatedToolKind::Execute), Some(cmd)) => {
            serde_json::json!({ "command": cmd })
        }
        (Some(astra_turn_core::cloud_approval_policy::CloudGatedToolKind::Write), Some(path)) => {
            serde_json::json!({ "path": path })
        }
        _ => Value::Null,
    }
}

fn approval_scope_context_for_tool(
    tool: &str,
    args: &Value,
    source_agent_present: bool,
    workspace_untrusted: bool,
) -> astra_turn_core::permission::scope::ScopeAvailabilityContext {
    astra_turn_core::permission::scope::scope_context_for_tool_request(
        tool,
        args,
        astra_turn_core::permission::engine::risk_tags_for_request(tool, args),
        source_agent_present,
        workspace_untrusted,
    )
}

fn approval_has_stable_memory_target(tool: &str, args: &Value) -> bool {
    astra_turn_core::permission::memory_profile::permission_memory_profile(tool, args)
        .has_stable_target
}

fn approval_default_always_scope(
    ctx: &astra_turn_core::permission::scope::ScopeAvailabilityContext,
) -> astra_turn_core::permission::scope::AllowScope {
    astra_turn_core::permission::scope::default_always_scope(ctx)
}

fn approval_memory_preview(tool: &str, args: &Value, scope_label: Option<&str>) -> String {
    let location = scope_label
        .map(|label| format!("under `{label}/`"))
        .unwrap_or_else(|| "in this workspace".to_string());

    astra_turn_core::permission::match_target::remember_preview(tool, args, &location)
}

fn audit_scope_for_always(
    scope: astra_turn_core::permission::scope::AllowScope,
) -> astra_turn_core::permission::audit::AllowScope {
    match scope {
        astra_turn_core::permission::scope::AllowScope::OnceThisCall => {
            astra_turn_core::permission::audit::AllowScope::OnceThisCall
        }
        astra_turn_core::permission::scope::AllowScope::RestOfTurn => {
            astra_turn_core::permission::audit::AllowScope::RestOfTurn
        }
        astra_turn_core::permission::scope::AllowScope::RestOfSession => {
            astra_turn_core::permission::audit::AllowScope::RestOfSession
        }
        astra_turn_core::permission::scope::AllowScope::Project => {
            astra_turn_core::permission::audit::AllowScope::Project
        }
        astra_turn_core::permission::scope::AllowScope::User => {
            astra_turn_core::permission::audit::AllowScope::User
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ApprovalMemoryAction {
    None,
    RecordAllowTurn,
    RecordAllowSession,
    RecordDenySession,
    PersistProjectRule,
    PersistUserRule,
}

fn approval_memory_action(
    response: &chat_stream::ApprovalResponse,
    always_scope: astra_turn_core::permission::scope::AllowScope,
    stale_revalidation_passed: bool,
) -> ApprovalMemoryAction {
    use crate::cli::chat_stream::ApprovalResponse;
    use astra_turn_core::permission::scope::AllowScope;

    if response.is_approved() && !stale_revalidation_passed {
        return ApprovalMemoryAction::RecordDenySession;
    }

    match response {
        ApprovalResponse::AllowOnce => ApprovalMemoryAction::None,
        ApprovalResponse::AlwaysAllow => {
            let selected_scope = response.always_scope(always_scope).unwrap_or(always_scope);
            match selected_scope {
                AllowScope::Project => ApprovalMemoryAction::PersistProjectRule,
                AllowScope::RestOfSession => ApprovalMemoryAction::RecordAllowSession,
                AllowScope::RestOfTurn => ApprovalMemoryAction::RecordAllowTurn,
                AllowScope::OnceThisCall => ApprovalMemoryAction::None,
                AllowScope::User => ApprovalMemoryAction::PersistUserRule,
            }
        }
        ApprovalResponse::Deny => ApprovalMemoryAction::None,
    }
}

fn persist_scoped_allow_rule(
    pm: &mut crate::cli::permission_manager::PermissionManager,
    target: astra_turn_core::permission::audit::PersistTarget,
    tool: &str,
    args: &Value,
    match_target: Option<&astra_turn_core::permission::match_target::AllowMatchTarget>,
    save_warning_tx: Option<&chat_stream::StreamEventTx>,
) {
    let default_target =
        astra_turn_core::permission::match_target::default_match_target(tool, args);
    let match_target = match_target.unwrap_or(&default_target);
    let location = match target {
        astra_turn_core::permission::audit::PersistTarget::Project => "in this workspace",
        astra_turn_core::permission::audit::PersistTarget::User => "for this user",
    };
    let remember_preview =
        astra_turn_core::permission::match_target::remember_preview(tool, args, location);
    pm.record_approval_with_match_target(tool, args, match_target, true);
    let rule = crate::cli::permission_manager::PermissionManager::make_allow_rule_with_match_target(
        tool,
        args,
        match_target,
    );
    match target {
        astra_turn_core::permission::audit::PersistTarget::Project => pm.add_allow_rule(&rule),
        astra_turn_core::permission::audit::PersistTarget::User => pm.add_user_allow_rule(&rule),
    }
    if let Some(err) = pm.take_last_save_error() {
        let target_label = match target {
            astra_turn_core::permission::audit::PersistTarget::Project => ".astra/permissions.json",
            astra_turn_core::permission::audit::PersistTarget::User => "~/.astra/permissions.json",
        };
        astra_core::agent_warn!(
            "permission",
            "Don't ask again for {remember_preview} is session-only; failed to save rule {rule} to {target_label}: {err}"
        );
        if let Some(tx) = save_warning_tx {
            try_send_stream_event(
                tx,
                chat_stream::StreamEvent::StatusLine(format!(
                    "Failed to save don't-ask-again rule for {remember_preview} to {target_label}: {err}"
                )),
            );
        }
    }
}

/// Synchronous callers are limited to lifecycle edges and destructor-time
/// snapshots. They must never block a Tokio worker; bounded-queue saturation
/// is observable and durable state remains authoritative.
fn try_send_stream_event(tx: &chat_stream::StreamEventTx, event: chat_stream::StreamEvent) -> bool {
    if let Err(error) = tx.try_send(event) {
        // Never enqueue a warning into the same queue that just rejected the
        // original event: under saturation that warning is lost too and gives
        // a false sense of observability. Lifecycle callers also publish to
        // the direct sink when one exists; the bounded channel remains a
        // best-effort projection, while this structured error makes the gap
        // explicit to telemetry without blocking a Tokio worker or spawning an
        // unbounded retry task.
        tracing::error!(%error, "bounded stream projection dropped a lifecycle event");
        return false;
    }
    true
}

fn apply_approval_memory_action(
    pm: &mut crate::cli::permission_manager::PermissionManager,
    action: ApprovalMemoryAction,
    tool: &str,
    args: &Value,
    match_target: Option<&astra_turn_core::permission::match_target::AllowMatchTarget>,
    save_warning_tx: Option<&chat_stream::StreamEventTx>,
) {
    let default_target =
        astra_turn_core::permission::match_target::default_match_target(tool, args);
    let match_target = match_target.unwrap_or(&default_target);
    match action {
        ApprovalMemoryAction::None => {}
        ApprovalMemoryAction::RecordAllowTurn => {
            pm.record_turn_approval_with_match_target(tool, args, match_target, true);
        }
        ApprovalMemoryAction::RecordAllowSession => {
            pm.record_approval_with_match_target(tool, args, match_target, true);
        }
        ApprovalMemoryAction::RecordDenySession => {
            pm.record_approval(tool, Some(args), false);
        }
        ApprovalMemoryAction::PersistProjectRule => {
            persist_scoped_allow_rule(
                pm,
                astra_turn_core::permission::audit::PersistTarget::Project,
                tool,
                args,
                Some(match_target),
                save_warning_tx,
            );
        }
        ApprovalMemoryAction::PersistUserRule => {
            persist_scoped_allow_rule(
                pm,
                astra_turn_core::permission::audit::PersistTarget::User,
                tool,
                args,
                Some(match_target),
                save_warning_tx,
            );
        }
    }
}

pub use astra_turn_core::chat_turn_sse_dispatch::ChatTurnEdgePending;

// Re-export effects types for callers
pub(crate) use crate::cli::effects::{ChatPrepPhaseLabel, ChatTurnPrepLineGuard};
pub(crate) use crate::cli::effects::{
    Spinner, ThinkingPreviewPane, ToolRunningLineSpinner, TtftWaitLineSpinner,
};

/// Controls how terminal output is rendered during an agentic loop turn.
///
/// Replaces the previous scatter of `quiet`, `suppress_intermediate_output`,
/// and `hide_streaming_assistant_text` booleans with a single typed policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RenderPolicy {
    /// Full interactive streaming: text deltas, spinners, tool progress, and
    /// headless lines all visible.
    Stream,
    /// Plan decomposition: suppress assistant `text_delta`, but show reasoning
    /// in the thinking viewport.  Tool UI and headless lines are still visible.
    PlanDecompose,
    /// Suppress all intermediate work (spinners, text, tool UI, headless
    /// lines).  If the turn has no tool calls, the final text is rendered
    /// one-shot at stream completion.
    FinalOnly,
    /// Complete silence: no terminal output at all.
    Silent,
}

impl RenderPolicy {
    /// True when no terminal output should be produced.
    pub fn is_silent(self) -> bool {
        matches!(self, Self::Silent)
    }

    /// True when streaming text deltas should be suppressed.
    pub fn suppress_text(self) -> bool {
        !matches!(self, Self::Stream)
    }

    /// True when terminal final text should be suppressed.
    ///
    /// PlanDecompose suppresses streaming deltas only. The agentic loop host
    /// must still render the final answer/interruption once the turn settles;
    /// otherwise plan-mode aborts look like silent stops.
    pub fn suppress_final_text(self) -> bool {
        matches!(self, Self::Silent)
    }

    /// True when tool UI (spinners, progress) should be suppressed.
    pub fn suppress_tool_ui(self) -> bool {
        matches!(self, Self::FinalOnly | Self::Silent)
    }

    /// True when headless-round terminal lines should be suppressed.
    pub fn suppress_headless(self) -> bool {
        matches!(self, Self::FinalOnly | Self::Silent)
    }
}

/// When set, SSE `tool_request` / `approval_required` are handled and posted to the cloud API.
pub(crate) struct EdgeSseContext<'a> {
    pub api: &'a astra_thin_client::ThinClient,
    pub token: &'a str,
    /// Empty for a model-only stream with no Edge callback target.
    pub executor_id: &'a str,
    pub executor: std::sync::Arc<crate::edge_tools::ToolExecutor>,
    pub render_policy: RenderPolicy,
    pub perm_manager: Option<&'a mut crate::cli::permission_manager::PermissionManager>,
    /// Optional cancellation token to abort SSE stream on auth failure.
    pub cancel_token: Option<&'a tokio_util::sync::CancellationToken>,
    /// Optional channel for forwarding fine-grained stream events.
    pub stream_event_tx: Option<chat_stream::StreamEventTx>,
    /// Optional direct stream sink. Used by spawned child agents to
    /// avoid an unbounded intermediate channel in the live-output path.
    pub stream_event_sink: Option<chat_stream::SharedStreamEventSink>,
    /// Optional channel for async tool approval requests during plan execution.
    pub approval_request_tx: Option<chat_stream::ApprovalRequestTx>,
    /// Optional channel for native TUI ask_user prompts.
    pub ask_user_request_tx: Option<chat_stream::AskUserRequestTx>,
    /// Skill resolver for intercepting "skill" tool calls in the SSE stream.
    pub skill_resolver: Option<std::sync::Arc<dyn astra_runtime::turn::skill_tool::SkillResolver>>,
    /// Plan subtasks retain their existing non-file compensation boundary.
    pub compensate_non_file_on_failure: bool,
    /// Incremental turn snapshot mirrored during SSE consumption so forced
    /// cancellation can recover partial text, ids, usage, and tool audit data.
    pub incremental_state:
        Option<std::sync::Arc<astra_turn_core::turn_event_sink::IncrementalTurnState>>,
    /// Fresh headless requests bind this authority from accepted SSE identity
    /// before the first edge action. Interactive/sub-run paths leave it unset.
    pub request_session_execution_lease: Option<
        std::sync::Arc<crate::cli::session::session_execution_lease::RequestSessionExecutionLease>,
    >,
}

// ─── CLI SSE stream host ─────────────────────────────────────────────────────
//
// Implements the runtime's `SseStreamHost` trait, wiring terminal rendering,
// local tool execution, and permission prompts into the generic SSE consumer.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApprovalWaitError {
    /// Preserve the channel owner's cause for enqueue or response failure.
    InterfaceUnavailable(chat_stream::InteractiveRequestEnqueueError),
    PermissionModePending,
    AdmissionClosed,
    ObserverUnavailable,
}

/// CLI host for SSE stream consumption.
///
/// Delegates protocol parsing to runtime's [`consume_sse_stream`] while handling:
/// - Terminal rendering (spinners, text deltas) via [`StreamRenderState`]
/// - Edge tool execution via [`crate::edge_tools::ToolExecutor`]
/// - Approval prompts via [`crate::cli::permission_manager::PermissionManager`]
/// - Cloud API posting (tool results, approvals) via [`astra_thin_client::ThinClient`]
struct CliSseStreamHost<'a> {
    observer: CliSseObserver<'a>,
    edge: CliSseEdgeHost<'a>,
}

#[derive(Clone, Default)]
struct EdgeStop {
    admission: tokio_util::sync::CancellationToken,
    foreground: tokio_util::sync::CancellationToken,
}

#[derive(Clone)]
struct CliSseShared<'a> {
    executor: std::sync::Arc<crate::edge_tools::ToolExecutor>,
    render_policy: RenderPolicy,
    render: std::sync::Arc<std::sync::Mutex<StreamRenderState>>,
    cancel_token: Option<&'a tokio_util::sync::CancellationToken>,
    stream_event_tx: Option<chat_stream::StreamEventTx>,
    observer_failure: std::sync::Arc<std::sync::atomic::AtomicU8>,
    stream_event_sink: Option<chat_stream::SharedStreamEventSink>,
    incremental_state:
        Option<std::sync::Arc<astra_turn_core::turn_event_sink::IncrementalTurnState>>,
    request_session_execution_lease: Option<
        std::sync::Arc<crate::cli::session::session_execution_lease::RequestSessionExecutionLease>,
    >,
    // Receipts accepted by the observer but not yet consumed by ordered Edge work.
    pending_approval_supersessions:
        tokio::sync::watch::Sender<std::collections::HashSet<(String, String)>>,
    pending_superseded_approval_notice: Arc<Mutex<bool>>,
    strict_stream_json: bool,
    has_permission_owner: bool,
    edge_stop: EdgeStop,
}

struct CliSseObserver<'a> {
    shared: CliSseShared<'a>,
    accepted_session_id: Option<String>,
    last_permission_selection: Option<astra_turn_types::RunPermissionModeSelection>,
    server_tool_calls: std::collections::HashMap<String, ServerToolCallState>,
    server_tool_completed_ids: std::collections::HashSet<String>,
    server_tool_completed_calls: std::collections::HashMap<String, ServerToolCallState>,
    server_tool_client_owned_ids: std::collections::HashSet<String>,
    server_tool_completed_terminals:
        std::collections::HashMap<String, ServerToolTerminalFingerprint>,
    server_tool_protocol_error: Option<String>,
    server_tool_sequence: u64,
    explain_analyze_enabled: bool,
    last_context_system_prompt_tokens: Option<u32>,
    last_server_context_estimate: Option<astra_turn_types::ContextWindowUsage>,
    last_context_window_policy: Option<(u64, u64)>,
    last_bound_run_id: Option<String>,
    pending_session_binding: Option<String>,
    pending_run_binding: Option<String>,
    last_context_window_measured: Option<Option<u64>>,
    last_request_token_usage: Option<Option<astra_turn_types::RequestTokenUsage>>,
    stream_json_exchange: Option<crate::cli::stream::stream_json::StreamJsonExchange>,
    pending_reliable_stream_event: Option<chat_stream::StreamEvent>,
    pending_explain_analyze_snapshot: Option<chat_stream::StreamEvent>,
    explain_analyze_observer_gap: bool,
    output_transport_failure: Option<crate::cli::stream::streaming_types::OutputTransportFailure>,
    hard_failure_before_output: bool,
}

struct CliSseEdgeHost<'a> {
    shared: CliSseShared<'a>,
    last_permission_selection: Option<astra_turn_types::RunPermissionModeSelection>,
    api: &'a astra_thin_client::ThinClient,
    token: String,
    owner_auth_snapshot: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    executor_id: &'a str,
    edge_agent_id: String,
    perm_manager: Option<&'a mut crate::cli::permission_manager::PermissionManager>,
    last_bound_run_id: Option<String>,
    batch_epoch: Option<astra_tools::detach::ForegroundWaitEpoch>,
    approval_request_tx: Option<chat_stream::ApprovalRequestTx>,
    ask_user_request_tx: Option<chat_stream::AskUserRequestTx>,
    skill_resolver: Option<std::sync::Arc<dyn astra_runtime::turn::skill_tool::SkillResolver>>,
    cloud_pre_approved: std::collections::HashSet<(String, String)>,
    queued_approvals: std::collections::HashMap<(String, String), QueuedCloudApproval>,
    superseded_approvals: std::collections::HashMap<String, std::collections::HashSet<String>>,
    active_execution_cancel: Option<tokio_util::sync::CancellationToken>,
    tool_result_identities: std::collections::HashMap<String, ToolResultIdentity>,
    non_file_rollback: Option<(u32, u64, u64)>,
    auth_failure: bool,
    callback_failure: Option<astra_core::ClassifiedError>,
    callback_failure_run_id: Option<String>,
}

impl<'a> Deref for CliSseStreamHost<'a> {
    type Target = CliSseEdgeHost<'a>;
    fn deref(&self) -> &Self::Target {
        &self.edge
    }
}
impl DerefMut for CliSseStreamHost<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.edge
    }
}
impl<'a> Deref for CliSseEdgeHost<'a> {
    type Target = CliSseShared<'a>;
    fn deref(&self) -> &Self::Target {
        &self.shared
    }
}
impl DerefMut for CliSseEdgeHost<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.shared
    }
}
impl<'a> Deref for CliSseObserver<'a> {
    type Target = CliSseShared<'a>;
    fn deref(&self) -> &Self::Target {
        &self.shared
    }
}
impl DerefMut for CliSseObserver<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.shared
    }
}

#[derive(Debug)]
enum CliSseControl {
    Session(String),
    Approval(CloudApprovalResolution),
    Permission {
        run_id: String,
        selection: astra_turn_types::RunPermissionModeSelection,
    },
}

fn request_token_usage_from_accum(
    accum: &ChatTurnSseAccum,
) -> Option<astra_turn_types::RequestTokenUsage> {
    accum.current_request_usage
}

fn terminal_output_failure_for_event(
    hard_failure_before_output: bool,
    output_failure: Option<crate::cli::stream::streaming_types::OutputTransportFailure>,
) -> Option<crate::cli::stream::streaming_types::OutputTransportFailure> {
    (!hard_failure_before_output)
        .then_some(output_failure)
        .flatten()
}

fn server_context_window_policy_from_accum(accum: &ChatTurnSseAccum) -> Option<(u64, u64)> {
    let trace = accum.context_manifest_trace.as_ref()?;
    let raw = trace
        .pointer("/context_window_policy/raw_context_window_tokens")?
        .as_u64()?;
    let usable = trace
        .pointer("/context_window_policy/usable_input_limit_tokens")?
        .as_u64()?;
    (raw > 0 && usable > 0 && usable <= raw).then_some((raw, usable))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ToolResultIdentity {
    work_attribution: Option<astra_services::runs::WorkInvocationAttribution>,
    session_id: String,
    run_id: String,
    turn_chain_id: String,
    request_id: String,
    execution_deadline_unix_ms: u64,
    execution_deadline_at: tokio::time::Instant,
}

impl ToolResultIdentity {
    fn from_batch_request(req: &ToolBatchRequest) -> Self {
        Self {
            work_attribution: req.work_attribution.clone(),
            session_id: req.session_id.clone(),
            run_id: req.run_id.clone(),
            turn_chain_id: req.turn_chain_id.clone(),
            request_id: req.request_id.clone(),
            execution_deadline_unix_ms: req.execution_deadline_unix_ms,
            execution_deadline_at: req.execution_deadline_at,
        }
    }

    fn same_wire_identity(&self, other: &Self) -> bool {
        self.work_attribution == other.work_attribution
            && self.session_id == other.session_id
            && self.run_id == other.run_id
            && self.turn_chain_id == other.turn_chain_id
            && self.request_id == other.request_id
            && self.execution_deadline_unix_ms == other.execution_deadline_unix_ms
    }
}

const EDGE_AUTH_FAILURE_MESSAGE: &str = "Could not confirm the original account while delivering a tool response. Check the connection and sign in to that account if needed.";
const EDGE_EXECUTION_DEADLINE_UNCONFIRMED: &str = "Tool execution deadline expired or could not be confirmed on this client; the tool was not started. Check client and server clocks if unexpected.";

fn is_edge_auth_failure(e: &astra_thin_client::ThinClientError) -> bool {
    match e {
        astra_thin_client::ThinClientError::CallbackOwnerUnconfirmed
        | astra_thin_client::ThinClientError::CallbackOwnerUnconfirmedAfterAttempt(_)
        | astra_thin_client::ThinClientError::CallbackAuthRefreshUnconfirmed(_) => true,
        astra_thin_client::ThinClientError::CallbackRetryAuthFailed { auth, .. } => {
            is_edge_auth_failure(auth)
        }
        astra_thin_client::ThinClientError::Api { status, .. } => status.as_u16() == 401,
        _ => false,
    }
}

fn apply_edge_callback_failure_result(
    accum: &mut ChatTurnSseAccum,
    callback_failure: Option<astra_core::ClassifiedError>,
) {
    if let Some(failure) = callback_failure {
        let selected_terminal = (accum.has_authoritative_failed_terminal()
            || accum.has_authoritative_interrupted_terminal())
        .then(|| accum.observed_root_terminal())
        .flatten()
        .map(|terminal| {
            (
                terminal.error_kind,
                terminal.error.clone().or_else(|| {
                    terminal
                        .interruption
                        .as_ref()
                        .map(|record| record.user_message.clone())
                }),
            )
        });
        let preserve_existing_kind = accum.error_kind.is_some_and(|kind| match kind {
            astra_core::ErrorKind::Cancelled => false,
            astra_core::ErrorKind::Unknown => failure.kind == astra_core::ErrorKind::Unknown,
            astra_core::ErrorKind::StreamTransport => matches!(
                failure.kind,
                astra_core::ErrorKind::Unknown | astra_core::ErrorKind::StreamTransport
            ),
            _ => true,
        }) || selected_terminal.is_some();
        if preserve_existing_kind {
            if accum
                .error_kind
                .is_none_or(|kind| kind == astra_core::ErrorKind::Unknown)
                && let Some((kind, owner_message)) = selected_terminal
            {
                accum.error_kind = kind;
                if let Some(owner_message) = owner_message {
                    let prior = accum
                        .error_message
                        .take()
                        .filter(|prior| prior != &owner_message);
                    accum.error_message = Some(match prior {
                        Some(prior) => format!("{owner_message}\n{prior}"),
                        None => owner_message,
                    });
                }
            }
            if let Some(message) = accum.error_message.as_mut() {
                message.push('\n');
                message.push_str(&failure.message);
            } else {
                accum.error_message = Some(failure.message);
            }
        } else {
            // Callback detachment cancels the local observer. That synthetic
            // cancellation is not an additional execution failure.
            let prior = accum
                .error_message
                .take()
                .filter(|_| accum.error_kind != Some(astra_core::ErrorKind::Cancelled));
            accum.error_message = Some(match prior {
                Some(prior) => format!("{}\n{prior}", failure.message),
                None => failure.message,
            });
            accum.error_kind = Some(failure.kind);
        }
    }
}

pub(crate) fn edge_callback_detach_message(
    summary: &str,
    details: &impl std::fmt::Display,
) -> String {
    format!(
        "{summary}. This client detached.{}{details}",
        crate::cli::ui_adapter::ERROR_DETAILS
    )
}

fn tool_result_delivery_summary(
    error: &astra_thin_client::ThinClientError,
    outcome: Option<(&ToolBatchRequest, &str)>,
    single_failure: bool,
) -> String {
    use crate::cli::cli_config::cli_formatting::friendly_tool_display_name;
    let receipt = if is_edge_auth_failure(error) {
        EDGE_AUTH_FAILURE_MESSAGE
    } else if !single_failure {
        return "Some tool results need attention. Check what changed before repeating an action."
            .into();
    } else if matches!(
        error,
        astra_thin_client::ThinClientError::CallbackBookkeepingFailed(_)
    ) {
        return "The server received the tool result. Astra could not finish recording it on this device. Check what changed before repeating the action.".into();
    } else {
        "Astra could not confirm delivery of the result."
    };
    let Some((call, status)) = outcome else {
        return format!("{receipt} Check what changed before repeating an action.");
    };
    let name = friendly_tool_display_name(&call.tool);
    let name = name.escape_debug();
    match status {
        "completed" => format!(
            "{name} reported success on this device. {receipt} Check what changed before running it again."
        ),
        "failed" => format!(
            "{name} reported an error on this device. {receipt} Check what changed before running it again."
        ),
        "rejected" => format!("{name} was not started. {receipt}"),
        _ => format!("{receipt} Check what changed before repeating an action."),
    }
}

fn edge_callback_error_details(error: &astra_thin_client::ThinClientError) -> String {
    let details = match error {
        astra_thin_client::ThinClientError::Api { status, body } => {
            crate::cli::cli_config::cli_utils::read_api_error(status.as_u16(), body)
        }
        astra_thin_client::ThinClientError::CallbackAuthRefreshUnconfirmed(source) => format!(
            "{}; credential refresh did not settle before the callback stopped waiting and may still complete",
            edge_callback_error_details(source)
        ),
        _ => error.to_string(),
    };
    // API diagnostics may be truncated mid-token; use the conservative
    // projection that also redacts short and incomplete credential prefixes.
    astra_text_utils::credential_redaction::redact_credentials_for_display_streaming(
        &details,
        usize::MAX,
    )
    .expect("unbounded callback diagnostic projection")
    .0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecordedApprovalDecision {
    Allow,
    AllowSession,
    Deny,
    Timeout,
}

impl RecordedApprovalDecision {
    fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::AllowSession => "allow_session",
            Self::Deny => "deny",
            Self::Timeout => "timeout",
        }
    }
}

/// A recorded conflict can refer to a queued choice or a final decision.
/// Its receipt disposition supplies the evidence of resume authority.
fn recorded_approval_decision(
    error: &astra_thin_client::ThinClientError,
) -> Option<(RecordedApprovalDecision, bool)> {
    let astra_thin_client::ThinClientError::Api { status, body } = error else {
        return None;
    };
    if *status != reqwest::StatusCode::CONFLICT {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    if value.get("error_code").and_then(serde_json::Value::as_str)
        != Some("approval_decision_already_recorded")
    {
        return None;
    }
    let decision = match value
        .pointer("/metadata/decision")
        .and_then(serde_json::Value::as_str)
    {
        Some("allow") => RecordedApprovalDecision::Allow,
        Some("allow_session") => RecordedApprovalDecision::AllowSession,
        Some("deny") => RecordedApprovalDecision::Deny,
        Some("timeout") => RecordedApprovalDecision::Timeout,
        _ => return None,
    };
    let resumed = value
        .pointer("/metadata/disposition")
        .and_then(Value::as_str)
        == Some("resumed");
    Some((decision, resumed))
}

fn durable_allow_was_acknowledged(
    result: &Result<ApprovalAcknowledgement, PostApprovalError>,
) -> bool {
    matches!(
        result,
        Ok(ApprovalAcknowledgement::Final)
            | Err(PostApprovalError::AlreadyRecorded(
                RecordedApprovalDecision::Allow | RecordedApprovalDecision::AllowSession,
                true,
            ))
    )
}

// Both callback handlers route 401 through mark_edge_auth_failure before this classifier.
fn edge_callback_error_kind(error: &astra_thin_client::ThinClientError) -> astra_core::ErrorKind {
    match error {
        astra_thin_client::ThinClientError::CallbackRetryAuthFailed { previous, .. } => {
            edge_callback_error_kind(previous)
        }
        astra_thin_client::ThinClientError::Api { status, body }
            if *status == reqwest::StatusCode::CONFLICT
                && serde_json::from_str::<Value>(body).is_ok_and(|value| {
                    value.get("error_code").and_then(Value::as_str)
                        == Some(astra_thin_client::EDGE_CALLBACK_PAYLOAD_CONFLICT_CODE)
                }) =>
        {
            astra_core::ErrorKind::ContractViolation
        }
        astra_thin_client::ThinClientError::Api { status, body } if status.is_server_error() => {
            if serde_json::from_str::<Value>(body).is_ok_and(|value| {
                value.get("error_code").and_then(Value::as_str)
                    == Some(astra_core::ErrorKind::DatabaseError.as_str())
            }) {
                astra_core::ErrorKind::DatabaseError
            } else {
                astra_core::ErrorKind::Unknown
            }
        }
        astra_thin_client::ThinClientError::Api { .. } => astra_core::ErrorKind::Unknown,
        error if error.is_transport() => astra_core::ErrorKind::Unknown,
        astra_thin_client::ThinClientError::CallbackDeadlineExpired
        | astra_thin_client::ThinClientError::CallbackTaskFailed(_)
        | astra_thin_client::ThinClientError::CallbackBookkeepingFailed(_)
        | astra_thin_client::ThinClientError::CallbackRetryCancelled => {
            astra_core::ErrorKind::Unknown
        }
        _ => astra_core::ErrorKind::ContractViolation,
    }
}

/// RAII guard: installs a `ToolProgressSink` on the edge
/// `ToolExecutor`, spawns a ticker task that polls the sink every
/// ~200ms and emits `StreamEvent::ToolOutput`, and on drop aborts
/// the ticker + clears the sink. Scoped to a single `execute_tool`
/// call so back-to-back bash invocations each get a fresh sink
/// (counters restart from zero).
struct BashProgressGuard {
    executor: std::sync::Arc<crate::edge_tools::ToolExecutor>,
    ticker: Option<tokio::task::JoinHandle<()>>,
    /// Cloned observer tx so the `Drop` impl can emit one last
    /// `ToolOutput` snapshot after the pipe's final drain ran.
    /// Populated only when an observer was present at install time.
    final_event_tx: Option<chat_stream::StreamEventTx>,
    /// Tool name for the final `ToolOutput` snapshot.
    tool_name: String,
}

impl BashProgressGuard {
    fn install(
        executor: &std::sync::Arc<crate::edge_tools::ToolExecutor>,
        tool_name: &str,
        stream_event_tx: Option<&chat_stream::StreamEventTx>,
    ) -> Self {
        let sink = std::sync::Arc::new(chat_stream::ToolProgressSink::new());
        executor.set_bash_progress_sink(Some(sink.clone()));

        // Spawn the ticker only when there's an observer listening —
        // otherwise we'd do ~5 sink reads/sec for nothing.
        let ticker = stream_event_tx.cloned().map(|tx| {
            let sink = sink.clone();
            let name = tool_name.to_string();
            tokio::spawn(async move {
                let mut last = (0u64, 0u64);
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(200));
                // Skip the first tick — it fires immediately and
                // would emit a 0/0 snapshot before the tool has
                // written anything.
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let (lines, bytes) = sink.snapshot();
                    if (lines, bytes) == last {
                        continue;
                    }
                    last = (lines, bytes);
                    if tx
                        .send(chat_stream::StreamEvent::ToolOutput {
                            name: name.clone(),
                            lines,
                            bytes,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            })
        });

        Self {
            executor: executor.clone(),
            ticker,
            final_event_tx: stream_event_tx.cloned(),
            tool_name: tool_name.to_string(),
        }
    }
}

impl Drop for BashProgressGuard {
    fn drop(&mut self) {
        // Emit one last ToolOutput snapshot so the TUI counter
        // reflects the final drain bytes.  `shell.rs::final_drain_*`
        // already calls `sink.record_chunk` on every post-exit byte
        // before returning, so by the time we get here the counters
        // are authoritative.  The ticker fires at ~200 ms cadence
        // and we abort it immediately after this snapshot, so
        // without this emit the displayed "N lines / K KB" can
        // undershoot by up to one tick.  Reading the sink is two
        // atomic loads and sending is best-effort (we swallow
        // closed-channel errors exactly like the ticker loop).
        if let (Some(sink), Some(tx)) = (
            self.executor.current_bash_progress_sink(),
            self.final_event_tx.as_ref(),
        ) {
            let (lines, bytes) = sink.snapshot();
            let _ = tx.try_send(chat_stream::StreamEvent::ToolOutput {
                name: self.tool_name.clone(),
                lines,
                bytes,
            });
        }
        if let Some(h) = self.ticker.take() {
            h.abort();
        }
        self.executor.set_bash_progress_sink(None);
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PostToolResultError {
    AuthRefreshFailed,
    TerminalAuthFailure(String),
    RequestFailed(String),
}

#[derive(Debug)]
enum PostApprovalError {
    AuthRefreshFailed,
    TerminalAuthFailure {
        previous: astra_thin_client::ThinClientError,
        retry: Option<astra_thin_client::ThinClientError>,
    },
    RequestFailed(String),
    AlreadyRecorded(RecordedApprovalDecision, bool),
    Superseded,
}

#[derive(Debug, PartialEq, Eq)]
enum ApprovalAcknowledgement {
    Final,
    Queued,
}

impl ApprovalAcknowledgement {
    fn from_response(response: &Value) -> Self {
        if response.get("queued").and_then(Value::as_bool) == Some(true) {
            Self::Queued
        } else {
            Self::Final
        }
    }
}

#[derive(Debug)]
struct CloudApproval {
    decision: astra_thin_client::ApprovalDecision,
    effect: Option<CloudApprovalEffect>,
    outcome: Option<tokio::sync::oneshot::Sender<chat_stream::ApprovalOutcome>>,
}

impl From<astra_thin_client::ApprovalDecision> for CloudApproval {
    fn from(decision: astra_thin_client::ApprovalDecision) -> Self {
        Self {
            decision,
            effect: None,
            outcome: None,
        }
    }
}

#[derive(Debug)]
enum CloudApprovalEffect {
    Remember {
        action: ApprovalMemoryAction,
        args: Value,
        match_target: Option<astra_turn_core::permission::match_target::AllowMatchTarget>,
    },
    PlanReview {
        approved: bool,
        mode: Option<crate::cli::permission_manager::PermissionMode>,
    },
}

struct QueuedCloudApproval {
    session_id: String,
    tool: String,
    approval: CloudApproval,
}

fn approval_decision_matches(
    decision: &astra_thin_client::ApprovalDecision,
    recorded: &str,
) -> bool {
    use astra_thin_client::ApprovalDecision;
    matches!(
        (decision, recorded),
        (ApprovalDecision::Allow, "allow")
            | (ApprovalDecision::AllowSession, "allow_session")
            | (ApprovalDecision::Deny, "deny")
    )
}

#[derive(Debug, serde::Deserialize)]
struct CloudApprovalResolution {
    run_id: String,
    request_id: String,
    decision: String,
    disposition: String,
}

const SUPERSEDED_APPROVAL_NOTICE: &str =
    "Newer guidance replaced this approval. The requested action was skipped.";

impl std::fmt::Display for PostApprovalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AuthRefreshFailed => write!(f, "approval callback authentication failed"),
            Self::TerminalAuthFailure { previous, retry } => {
                write!(
                    f,
                    "approval callback authentication failed: {}",
                    edge_callback_error_details(previous)
                )?;
                if let Some(retry) = retry {
                    write!(f, "; retry: {}", edge_callback_error_details(retry))?;
                }
                Ok(())
            }
            Self::RequestFailed(error) => f.write_str(error),
            Self::Superseded => f.write_str(SUPERSEDED_APPROVAL_NOTICE),
            Self::AlreadyRecorded(decision, _) => {
                write!(
                    f,
                    "approval_decision_already_recorded:{}",
                    decision.as_str()
                )
            }
        }
    }
}

impl PostToolResultError {
    fn is_terminal_auth(&self) -> bool {
        matches!(self, Self::AuthRefreshFailed | Self::TerminalAuthFailure(_))
    }
}

async fn settle_after_cancel<T>(
    future: impl std::future::Future<Output = T>,
    cancel: Option<&tokio_util::sync::CancellationToken>,
) -> Option<T> {
    tokio::pin!(future);
    if let Some(cancel) = cancel {
        if !cancel.is_cancelled() {
            tokio::select! {
                biased;
                result = &mut future => return Some(result),
                _ = cancel.cancelled() => {},
            }
        }
        tokio::time::timeout(
            crate::cli::stream::streaming_types::INTERACTIVE_CANCEL_TIMEOUT,
            future,
        )
        .await
        .ok()
    } else {
        Some(future.await)
    }
}

#[derive(Clone)]
struct EdgeCallbackTarget {
    api: astra_thin_client::ThinClient,
    token: String,
    executor_id: String,
    owner: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    cancel: Option<tokio_util::sync::CancellationToken>,
    status_tx: Option<chat_stream::StreamEventTx>,
    status_reported: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl astra_thin_client::client::InteractionHeaders for &mut CliSseEdgeHost<'_> {
    async fn headers(
        &mut self,
    ) -> Result<reqwest::header::HeaderMap, astra_thin_client::ThinClientError> {
        if !self.resolve_edge_owner_bearer().await {
            return Err(astra_thin_client::ThinClientError::CallbackOwnerUnconfirmed);
        }
        astra_thin_client::ThinClient::bearer_headers(&self.token)
    }
}

type ParallelCallbackOutcome = (
    Result<Value, astra_thin_client::ThinClientError>,
    Option<String>,
);
type ParallelCallbackResult = (String, ParallelCallbackOutcome, String);

async fn settle_parallel_callback<F, A>(delivery: F, acknowledge: A) -> ParallelCallbackOutcome
where
    F: Future<Output = Option<ParallelCallbackOutcome>>,
    A: FnOnce(),
{
    let result = match AssertUnwindSafe(delivery).catch_unwind().await {
        Ok(Some(result)) => result,
        Ok(None) => {
            return (
                Err(astra_thin_client::ThinClientError::CallbackTaskFailed(
                    "callback did not settle after interruption; server acknowledgement is unknown"
                        .into(),
                )),
                None,
            );
        }
        Err(payload) => {
            return (
                Err(astra_thin_client::ThinClientError::CallbackTaskFailed(
                    format!(
                        "callback panicked before acknowledgement; delivery outcome is unknown: {}",
                        panic_payload_summary(payload.as_ref())
                    ),
                )),
                None,
            );
        }
    };
    if result.0.is_ok()
        && let Err(error) = acknowledge_callback(acknowledge)
    {
        return (Err(error), result.1);
    }
    result
}

fn acknowledge_callback(
    acknowledge: impl FnOnce(),
) -> Result<(), astra_thin_client::ThinClientError> {
    std::panic::catch_unwind(AssertUnwindSafe(acknowledge)).map_err(|payload| {
        astra_thin_client::ThinClientError::CallbackBookkeepingFailed(panic_payload_summary(
            payload.as_ref(),
        ))
    })
}

type ParallelCallbackFailures = Vec<(String, String, astra_thin_client::ThinClientError)>;

struct QueuedParallelCallback {
    identity: Option<ToolResultIdentity>,
    run_id: String,
    request_id: String,
    edge_agent_id: String,
    tool: String,
    outcome: Arc<crate::edge_tools::ToolExecutionOutcome>,
    duration_ms: u64,
    deadline: tokio::time::Instant,
}

/// Owns the existing per-batch callback work. Only a small window becomes
/// Tokio tasks; queued entries share the already-owned outcome without copying it.
struct ParallelCallbacks {
    tasks: tokio::task::JoinSet<ParallelCallbackResult>,
    queued: std::collections::BTreeMap<
        tokio::time::Instant,
        std::collections::VecDeque<QueuedParallelCallback>,
    >,
    target: EdgeCallbackTarget,
    executor: Arc<crate::edge_tools::ToolExecutor>,
}

impl ParallelCallbacks {
    fn new(target: EdgeCallbackTarget, executor: Arc<crate::edge_tools::ToolExecutor>) -> Self {
        Self {
            tasks: tokio::task::JoinSet::new(),
            queued: std::collections::BTreeMap::new(),
            target,
            executor,
        }
    }

    fn enqueue(&mut self, mut callback: QueuedParallelCallback) {
        self.clamp_queued_for_cancel();
        if self
            .target
            .cancel
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            callback.deadline = callback.deadline.min(
                tokio::time::Instant::now()
                    + crate::cli::stream::streaming_types::INTERACTIVE_CANCEL_TIMEOUT,
            );
        }
        self.queued
            .entry(callback.deadline)
            .or_default()
            .push_back(callback);
        self.fill_window();
    }

    fn clamp_queued_for_cancel(&mut self) {
        if !self
            .target
            .cancel
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return;
        }
        let limit = tokio::time::Instant::now()
            + crate::cli::stream::streaming_types::INTERACTIVE_CANCEL_TIMEOUT;
        let later = self.queued.split_off(&limit);
        for (_, callbacks) in later {
            for mut callback in callbacks {
                callback.deadline = limit;
                self.queued.entry(limit).or_default().push_back(callback);
            }
        }
    }

    fn pop_queued(&mut self) -> Option<QueuedParallelCallback> {
        let mut entry = self.queued.first_entry()?;
        let result = entry.get_mut().pop_front();
        if entry.get().is_empty() {
            entry.remove();
        }
        result
    }

    fn fill_window(&mut self) {
        while self.tasks.len() < EDGE_CALLBACK_STREAM_WINDOW {
            let Some(callback) = self.pop_queued() else {
                break;
            };
            self.target
                .spawn_result(&mut self.tasks, Arc::clone(&self.executor), callback);
        }
    }

    fn is_empty(&self) -> bool {
        self.tasks.is_empty() && self.queued.is_empty()
    }

    fn expired_queued(&mut self) -> Option<ParallelCallbackResult> {
        if tokio::time::Instant::now() < *self.queued.first_key_value()?.0 {
            return None;
        }
        let callback = self.pop_queued().expect("queued deadline has a callback");
        Some((
            callback.run_id,
            (Err(astra_thin_client::ThinClientError::CallbackTaskFailed(
                "tool-result callback was not sent before its delivery or interruption deadline".into(),
            )), None),
            callback.request_id,
        ))
    }

    async fn join_next(
        &mut self,
    ) -> Option<Result<ParallelCallbackResult, tokio::task::JoinError>> {
        loop {
            self.clamp_queued_for_cancel();
            if let Some(result) = self.expired_queued() {
                self.fill_window();
                return Some(Ok(result));
            }
            let deadline = self.queued.first_key_value().map(|(deadline, _)| *deadline);
            let Some(deadline) = deadline else {
                let result = self.tasks.join_next().await;
                self.fill_window();
                return result;
            };
            let cancel = self
                .target
                .cancel
                .clone()
                .filter(|token| !token.is_cancelled());
            let cancelled = async move {
                match cancel {
                    Some(cancel) => cancel.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                biased;
                result = self.tasks.join_next() => {
                    self.fill_window();
                    return result;
                },
                _ = tokio::time::sleep_until(deadline) => {},
                _ = cancelled => {},
            }
        }
    }

    fn try_join_next(&mut self) -> Option<Result<ParallelCallbackResult, tokio::task::JoinError>> {
        self.clamp_queued_for_cancel();
        let result = self
            .tasks
            .try_join_next()
            .or_else(|| self.expired_queued().map(Ok));
        self.fill_window();
        result
    }
}

fn parallel_outcome_mut(
    outcome: &mut Arc<crate::edge_tools::ToolExecutionOutcome>,
) -> &mut crate::edge_tools::ToolExecutionOutcome {
    Arc::get_mut(outcome).expect("a sandbox result is changed only before callback delivery")
}

// Limit concurrent callback requests across CLI streams. The tool execution
// permit is never held while waiting here: a parent tool may need a child result.
const EDGE_CALLBACK_DELIVERY_CAPACITY: usize = 16;
const EDGE_CALLBACK_STREAM_WINDOW: usize = 4;

fn edge_callback_delivery_capacity() -> Arc<tokio::sync::Semaphore> {
    static CAPACITY: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    Arc::clone(
        CAPACITY
            .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(EDGE_CALLBACK_DELIVERY_CAPACITY))),
    )
}

async fn acquire_edge_callback_capacity(
    deadline: tokio::time::Instant,
) -> Result<tokio::sync::OwnedSemaphorePermit, astra_thin_client::ThinClientError> {
    tokio::time::timeout_at(deadline, edge_callback_delivery_capacity().acquire_owned())
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| {
            astra_thin_client::ThinClientError::CallbackTaskFailed(
                "tool-result callback was not sent before its delivery deadline".into(),
            )
        })
}

impl EdgeCallbackTarget {
    async fn bound_token(
        &self,
        owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    ) -> Option<String> {
        if !owner.is_current() {
            return None;
        }
        let account = owner
            .server_account_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())?;
        owner
            .profile_name
            .as_deref()
            .filter(|name| !name.trim().is_empty())?;
        let token = if let Some(binding) = &owner.native_binding {
            if binding.endpoint().trim_end_matches('/')
                != self.api.api_origin().trim_end_matches('/')
            {
                return None;
            }
            let snapshot = binding.snapshot_off_runtime().await.ok()?;
            if snapshot.astra_user_id != account {
                return None;
            }
            if snapshot.refresh_pending {
                session_runtime::owner_access_token(&self.api, owner, None).await?
            } else {
                snapshot.access_token
            }
        } else {
            owner.access_token().await?
        };
        owner.is_current().then_some(token)
    }

    fn spawn_result(
        &self,
        tasks: &mut tokio::task::JoinSet<ParallelCallbackResult>,
        executor: Arc<crate::edge_tools::ToolExecutor>,
        callback: QueuedParallelCallback,
    ) {
        let target = self.clone();
        tasks.spawn(async move {
            let run_id = callback.run_id.clone();
            let request_id = callback.request_id.clone();
            let delivery = async {
                let _permit = match acquire_edge_callback_capacity(callback.deadline).await {
                    Ok(permit) => permit,
                    Err(error) => return (Err(error), None),
                };
                let Some(identity) = callback.identity.as_ref() else {
                    return (
                        Err(astra_thin_client::ThinClientError::SseParse(
                            "cannot post a tool result without its scoped identity".into(),
                        )),
                        None,
                    );
                };
                // Construct and hash the transport payload only after capacity
                // is available; waiting callbacks share the existing outcome.
                let body = astra_thin_client::ToolResultRequest::new_with_hash(
                    astra_thin_client::ToolResultRequestParts {
                        session_id: identity.session_id.clone(),
                        run_id: identity.run_id.clone(),
                        turn_chain_id: identity.turn_chain_id.clone(),
                        request_id: identity.request_id.clone(),
                        edge_agent_id: callback.edge_agent_id.clone(),
                        status: edge_tool_outcome_status(&callback.outcome).to_string(),
                        output: callback.outcome.output.clone(),
                        duration_ms: callback.duration_ms,
                        tool_result_fields: callback.outcome.tool_result_fields.clone(),
                    },
                );
                target.post_with_capacity(&body, callback.deadline).await
            };
            let result = settle_parallel_callback(
                settle_after_cancel(delivery, target.cancel.as_ref()),
                || {
                    crate::cli::edge_lifecycle::record_completed_request(
                        callback.request_id.clone(),
                    );
                    executor.acknowledge_delivered_task_result(
                        &callback.tool,
                        callback.outcome.tool_result_fields.as_ref(),
                    );
                },
            )
            .await;
            (run_id, result, request_id)
        });
    }

    async fn post_with_token(
        &self,
        body: &astra_thin_client::ToolResultRequest,
        deadline: tokio::time::Instant,
        token: &str,
        previous_attempt: bool,
    ) -> Result<Value, astra_thin_client::ThinClientError> {
        let owner_current = || self.owner.as_ref().is_none_or(|owner| owner.is_current());
        let post = self.api.post_tool_result(
            Some(token),
            Some(&self.executor_id),
            body,
            astra_thin_client::client::ToolResultDelivery {
                budget: deadline.saturating_duration_since(tokio::time::Instant::now()),
                owner_current: &owner_current,
                cancel: self.cancel.as_ref(),
                previous_attempt,
            },
        );
        tokio::pin!(post);
        if self.status_tx.is_some() {
            tokio::select! {
                result = &mut post => result,
                _ = tokio::time::sleep(std::time::Duration::from_secs(2)) => {
                    self.report_wait_status();
                    post.await
                }
            }
        } else {
            post.await
        }
    }

    fn report_wait_status(&self) {
        let Some(status_tx) = &self.status_tx else {
            return;
        };
        let claimed = self.status_reported.as_ref().is_none_or(|reported| {
            reported
                .compare_exchange(
                    false,
                    true,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                )
                .is_ok()
        });
        if claimed
            && status_tx
                .try_send(chat_stream::StreamEvent::StatusLine(
                    "Waiting for the server to confirm the tool result…".into(),
                ))
                .is_err()
            && let Some(reported) = &self.status_reported
        {
            reported.store(false, std::sync::atomic::Ordering::Relaxed);
        }
    }

    async fn post(
        &self,
        body: &astra_thin_client::ToolResultRequest,
        deadline: tokio::time::Instant,
    ) -> (
        Result<Value, astra_thin_client::ThinClientError>,
        Option<String>,
    ) {
        let _permit = match acquire_edge_callback_capacity(deadline).await {
            Ok(permit) => permit,
            Err(error) => return (Err(error), None),
        };
        self.post_with_capacity(body, deadline).await
    }

    async fn post_with_capacity(
        &self,
        body: &astra_thin_client::ToolResultRequest,
        deadline: tokio::time::Instant,
    ) -> (
        Result<Value, astra_thin_client::ThinClientError>,
        Option<String>,
    ) {
        let mut token = self.token.clone();
        let mut updated_token = None;
        if let Some(owner) = self.owner.as_ref() {
            if !owner.is_current() {
                return (
                    Err(astra_thin_client::ThinClientError::CallbackOwnerUnconfirmed),
                    None,
                );
            }
            match tokio::time::timeout_at(deadline, self.bound_token(owner)).await {
                Ok(Some(current)) if owner.is_current() => {
                    if current != token {
                        updated_token = Some(current.clone());
                        token = current;
                    }
                }
                Ok(_) => {
                    return (
                        Err(astra_thin_client::ThinClientError::CallbackOwnerUnconfirmed),
                        None,
                    );
                }
                Err(_) => {
                    return (
                        Err(astra_thin_client::ThinClientError::CallbackDeadlineExpired),
                        None,
                    );
                }
            }
        }
        let result = self.post_with_token(body, deadline, &token, false).await;
        if !matches!(&result, Err(astra_thin_client::ThinClientError::Api { status, .. }) if status.as_u16() == 401)
            || self
                .cancel
                .as_ref()
                .is_some_and(|cancel| cancel.is_cancelled())
        {
            return (result, updated_token);
        }
        let Some(owner) = self.owner.as_ref() else {
            return (result, updated_token);
        };
        if !owner.is_current() {
            return (
                result.map_err(|error| {
                    astra_thin_client::ThinClientError::callback_owner_unconfirmed(Some(error))
                }),
                None,
            );
        }
        let refresh = tokio::time::timeout_at(
            deadline,
            session_runtime::owner_access_token(&self.api, owner, Some(&token)),
        );
        // Credential owners settle an already-started rotation independently.
        // Stop waiting on stream cancellation while retaining the observed 401.
        let refreshed = if let Some(cancel) = self.cancel.as_ref() {
            tokio::select! {
                biased;
                refreshed = refresh => refreshed,
                _ = cancel.cancelled() => {
                    let Err(error) = result else {
                        unreachable!("refresh follows an observed 401");
                    };
                    return (
                        Err(astra_thin_client::ThinClientError::CallbackAuthRefreshUnconfirmed(Box::new(error))),
                        updated_token,
                    );
                },
            }
        } else {
            refresh.await
        };
        let token = match refreshed {
            Ok(Some(token)) if owner.is_current() => token,
            Ok(_) if !owner.is_current() => {
                return (
                    result.map_err(|error| {
                        astra_thin_client::ThinClientError::callback_owner_unconfirmed(Some(error))
                    }),
                    None,
                );
            }
            Ok(_) => return (result, updated_token),
            // Preserve the observed 401 and the unsettled refresh separately.
            Err(_) => {
                let Err(error) = result else {
                    unreachable!("refresh follows an observed 401");
                };
                return (
                    Err(
                        astra_thin_client::ThinClientError::CallbackAuthRefreshUnconfirmed(
                            Box::new(error),
                        ),
                    ),
                    None,
                );
            }
        };
        if self
            .cancel
            .as_ref()
            .is_some_and(|cancel| cancel.is_cancelled())
        {
            return (result, Some(token));
        }
        let retry = self.post_with_token(body, deadline, &token, true).await;
        if matches!(
            &retry,
            Err(astra_thin_client::ThinClientError::CallbackOwnerUnconfirmed
                | astra_thin_client::ThinClientError::CallbackOwnerUnconfirmedAfterAttempt(_))
        ) {
            let Err(previous) = result else {
                unreachable!("refresh follows an observed 401");
            };
            let Err(auth) = retry else {
                unreachable!("owner failure is an error");
            };
            return (
                Err(
                    astra_thin_client::ThinClientError::CallbackRetryAuthFailed {
                        previous: Box::new(previous),
                        auth: Box::new(auth),
                    },
                ),
                None,
            );
        }
        if matches!(
            &retry,
            Err(astra_thin_client::ThinClientError::CallbackRetryCancelled
                | astra_thin_client::ThinClientError::CallbackDeadlineExpired)
        ) {
            // No retry was submitted; retain the response already observed.
            return (result, Some(token));
        }
        (retry, Some(token))
    }
}

impl<'a> CliSseStreamHost<'a> {
    fn from_edge_ctx(ctx: EdgeSseContext<'a>, term_width: usize, render_md: bool) -> Self {
        Self::from_edge_ctx_with_auth(ctx, term_width, render_md, None)
    }

    fn from_edge_ctx_with_auth(
        ctx: EdgeSseContext<'a>,
        term_width: usize,
        render_md: bool,
        owner_auth_snapshot: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    ) -> Self {
        let suppress_reasoning = ctx.render_policy == RenderPolicy::Silent;
        let non_file_rollback = ctx.compensate_non_file_on_failure.then(|| {
            (
                ctx.executor
                    .journal_turn_index
                    .load(std::sync::atomic::Ordering::Acquire),
                astra_turn_core::database_snapshots::journal_checkpoint(
                    &ctx.executor.database_snapshot_journal,
                ),
                ctx.executor.session_state_checkpoint(),
            )
        });
        let shared =
            CliSseShared {
                executor: ctx.executor,
                render_policy: ctx.render_policy,
                render: std::sync::Arc::new(std::sync::Mutex::new(
                    StreamRenderState::with_term_width(term_width, render_md, suppress_reasoning),
                )),
                cancel_token: ctx.cancel_token,
                stream_event_tx: ctx.stream_event_tx,
                observer_failure: std::sync::Arc::new(std::sync::atomic::AtomicU8::new(0)),
                stream_event_sink: ctx.stream_event_sink,
                incremental_state: ctx.incremental_state,
                request_session_execution_lease: ctx.request_session_execution_lease,
                pending_approval_supersessions: tokio::sync::watch::Sender::default(),
                pending_superseded_approval_notice: Arc::new(Mutex::new(false)),
                strict_stream_json: false,
                has_permission_owner: ctx.perm_manager.is_some(),
                edge_stop: EdgeStop::default(),
            };
        let observer = CliSseObserver {
            shared: shared.clone(),
            accepted_session_id: shared.executor.active_session_id(),
            last_permission_selection: None,
            server_tool_calls: std::collections::HashMap::new(),
            server_tool_completed_ids: std::collections::HashSet::new(),
            server_tool_completed_calls: std::collections::HashMap::new(),
            server_tool_client_owned_ids: std::collections::HashSet::new(),
            server_tool_completed_terminals: std::collections::HashMap::new(),
            server_tool_protocol_error: None,
            server_tool_sequence: 0,
            explain_analyze_enabled: false,
            last_context_system_prompt_tokens: None,
            last_server_context_estimate: None,
            last_context_window_policy: None,
            last_bound_run_id: None,
            pending_session_binding: None,
            pending_run_binding: None,
            last_context_window_measured: None,
            last_request_token_usage: None,
            stream_json_exchange: None,
            pending_reliable_stream_event: None,
            pending_explain_analyze_snapshot: None,
            explain_analyze_observer_gap: false,
            output_transport_failure: None,
            hard_failure_before_output: false,
        };
        let edge = CliSseEdgeHost {
            shared,
            last_permission_selection: None,
            api: ctx.api,
            token: ctx.token.to_string(),
            owner_auth_snapshot,
            executor_id: ctx.executor_id,
            edge_agent_id: ctx.executor_id.to_string(),
            perm_manager: ctx.perm_manager,
            last_bound_run_id: None,
            batch_epoch: None,
            approval_request_tx: ctx.approval_request_tx,
            ask_user_request_tx: ctx.ask_user_request_tx,
            skill_resolver: ctx.skill_resolver,
            cloud_pre_approved: std::collections::HashSet::new(),
            queued_approvals: std::collections::HashMap::new(),
            superseded_approvals: std::collections::HashMap::new(),
            active_execution_cancel: None,
            tool_result_identities: std::collections::HashMap::new(),
            non_file_rollback,
            auth_failure: false,
            callback_failure: None,
            callback_failure_run_id: None,
        };
        Self { observer, edge }
    }
}
impl CliSseShared<'_> {
    // Rendering has one owner, accessed only for synchronous terminal updates.
    // The guard is never retained while a stream event or tool is awaited.
    fn render(&self) -> std::sync::MutexGuard<'_, StreamRenderState> {
        self.render
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn fail_stream_observer(&self, failure: StreamObserverFailure) {
        if self.cancel_token.is_some_and(|token| token.is_cancelled()) {
            return;
        }
        let _ = self.observer_failure.compare_exchange(
            0,
            failure as u8,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
        );
    }

    async fn emit_stream_event(&self, event: chat_stream::StreamEvent) {
        if self
            .observer_failure
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
        {
            return;
        }
        self.emit_stream_channel_event(event.clone()).await;
        if let Some(sink) = &self.stream_event_sink {
            sink.send(event);
        }
    }

    async fn emit_stream_channel_event(&self, event: chat_stream::StreamEvent) {
        if let Some(tx) = &self.stream_event_tx {
            let cancelled = async {
                match self.cancel_token {
                    Some(token) => token.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            };
            match tx.try_send(event) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    self.fail_stream_observer(StreamObserverFailure::Closed);
                }
                Err(tokio::sync::mpsc::error::TrySendError::Full(event)) => {
                    let sent = tokio::select! {
                        biased;
                        result = tx.send(event) => Some(result),
                        _ = cancelled => None,
                        _ = tokio::time::sleep(STREAM_OBSERVER_SEND_TIMEOUT), if !self.strict_stream_json => {
                            self.fail_stream_observer(StreamObserverFailure::Backpressure);
                            None
                        }
                    };
                    if matches!(sent, Some(Err(_))) {
                        self.fail_stream_observer(StreamObserverFailure::Closed);
                    }
                }
            }
        }
    }

    fn try_flush_superseded_approval_notice(&self) {
        let mut pending =
            astra_core::sync_poison::recover_mutex_lock(&self.pending_superseded_approval_notice);
        if *pending
            && self.stream_event_tx.as_ref().is_some_and(|tx| {
                tx.try_send(chat_stream::StreamEvent::SystemInfo(
                    SUPERSEDED_APPROVAL_NOTICE.into(),
                ))
                .is_ok()
            })
        {
            *pending = false;
        }
    }

    fn try_emit_stream_event(&self, event: chat_stream::StreamEvent) {
        if let Some(tx) = &self.stream_event_tx {
            if tx.capacity() <= RELIABLE_STREAM_EVENT_RESERVE {
                tracing::debug!(
                    "bounded stream observation sampled to reserve terminal delivery capacity"
                );
            } else {
                try_send_stream_event(tx, event.clone());
            }
        }
        if let Some(sink) = &self.stream_event_sink {
            sink.send(event);
        }
    }
}
impl CliSseObserver<'_> {
    fn sync_incremental_accum(&self, accum: &ChatTurnSseAccum) {
        let Some(incremental_state) = self.incremental_state.as_ref() else {
            return;
        };
        sync_incremental_accum_state(incremental_state, accum);
    }

    /// Observation events are useful to the interactive renderer, but they
    /// must not stop the SSE reader when a slow TUI falls behind.  The
    /// machine-readable stream-json exchange remains backpressured so its
    /// delivery contract is unchanged; the regular TUI path already treats
    /// the durable server stream and final accumulator as authoritative.
    async fn emit_stream_observation(&mut self, event: chat_stream::StreamEvent) {
        if self.stream_json_exchange.is_some()
            || matches!(event, chat_stream::StreamEvent::Token { .. })
        {
            self.emit_stream_event(event).await;
        } else {
            self.try_emit_stream_observation(event);
        }
    }

    /// Keep terminal publication outcomes out of the lossy observation lane.
    /// If the interactive queue is momentarily full, retain the outcome in a
    /// bounded host-owned slot so token traffic can keep the SSE reader moving
    /// while the TUI drains. Strict stream-json remains synchronous.
    async fn emit_reliable_stream_event(&mut self, event: chat_stream::StreamEvent) {
        if self.stream_json_exchange.is_some() {
            self.emit_stream_event(event).await;
            return;
        }
        let slot = match &event {
            chat_stream::StreamEvent::ExplainAnalyzeSnapshot { .. }
            | chat_stream::StreamEvent::ExplainAnalyzeRecovery { .. } => {
                &mut self.pending_explain_analyze_snapshot
            }
            _ => &mut self.pending_reliable_stream_event,
        };
        // There is at most one canonical value of each terminal kind per
        // exchange. If the queue is still full when a later value arrives,
        // retain the latest value in its own slot instead of dropping it or
        // allowing publication and capture repair to overwrite each other.
        if slot.is_some() {
            *slot = Some(event.clone());
            if let Some(sink) = &self.shared.stream_event_sink {
                sink.send(event);
            }
            return;
        }
        if let Some(tx) = &self.shared.stream_event_tx {
            match tx.try_send(event.clone()) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Full(event)) => {
                    *slot = Some(event);
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(event)) => {
                    *slot = Some(event);
                    tracing::error!("reliable terminal stream event receiver closed");
                }
            }
        }
        if let Some(sink) = &self.shared.stream_event_sink {
            sink.send(event);
        }
    }

    /// Try to put one retained terminal event back into the interactive
    /// channel without waiting on a potentially unread receiver. Keeping the
    /// value on Full/Closed lets the outer turn owner reconcile it before the
    /// TUI bridge closes.
    fn try_flush_reliable_stream_event_slot(
        tx: Option<&chat_stream::StreamEventTx>,
        slot: &mut Option<chat_stream::StreamEvent>,
    ) {
        let Some(event) = slot.take() else {
            return;
        };
        let Some(tx) = tx else {
            *slot = Some(event);
            return;
        };
        match tx.try_send(event) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(event)) => {
                *slot = Some(event);
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(event)) => {
                *slot = Some(event);
                tracing::error!(
                    "reliable terminal stream event receiver closed before terminal delivery"
                );
            }
        }
    }

    fn try_emit_stream_observation(&mut self, event: chat_stream::StreamEvent) {
        // Explain Analyze facts are live observations, but dropping one must
        // leave an integrity marker outside the same lossy queue. The
        // terminal accumulator can repair the projection; if that repair
        // cannot be delivered, the outer turn owner reports it as incomplete
        // before freezing the TUI transcript.
        if matches!(
            event,
            chat_stream::StreamEvent::ExplainAnalyze(_)
                | chat_stream::StreamEvent::ExplainAnalyzeGap
        ) {
            let mut dropped = false;
            if let Some(tx) = self.stream_event_tx.as_ref() {
                if tx.capacity() <= RELIABLE_STREAM_EVENT_RESERVE {
                    tracing::debug!(
                        "bounded Explain Analyze observation sampled; terminal repair required"
                    );
                    dropped = true;
                } else if !try_send_stream_event(tx, event.clone()) {
                    dropped = true;
                }
            }
            if dropped {
                self.explain_analyze_observer_gap = true;
            }
            if let Some(sink) = &self.stream_event_sink {
                sink.send(event);
            }
            return;
        }
        self.try_emit_stream_event(event);
    }

    /// Pin one call id to its first typed execution owner.  A later event
    /// carrying the opposite route is transport corruption, not a reason to
    /// erase an unresolved server call or silently accept a second terminal.
    fn validate_server_tool_event_owner(&self, event: &Value) -> Result<(), String> {
        let Some(owner) = server_tool_event_owner(event)? else {
            return Ok(());
        };
        let id = server_tool_completion_id(event)
            .or_else(|| server_tool_start_fields(event).and_then(|(id, _, _)| id));
        let Some(id) = id else {
            return Ok(());
        };
        let known = self
            .server_tool_calls
            .get(&id)
            .or_else(|| self.server_tool_completed_calls.get(&id));
        if let Some(known) = known
            && known.owner != owner
        {
            return Err(format!(
                "server tool call {id} changed execution owner from {:?} to {:?}",
                known.owner, owner
            ));
        }
        if owner == ServerToolRouteOwner::Server && self.server_tool_client_owned_ids.contains(&id)
        {
            return Err(format!(
                "server tool call {id} changed execution owner from Client to Server"
            ));
        }
        Ok(())
    }

    async fn observe_server_tool_start(&mut self, event: &Value) {
        let Some((event_id, name, args)) = server_tool_start_fields(event) else {
            return;
        };
        if !server_tool_event_has_authoritative_route(event) {
            return;
        }
        let id = event_id.unwrap_or_else(|| {
            self.server_tool_sequence = self.server_tool_sequence.saturating_add(1);
            format!("server-tool-{}", self.server_tool_sequence)
        });
        let parent_tool_use_id = event
            .get("parent_tool_use_id")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let owner = match server_tool_event_owner(event) {
            Ok(Some(owner)) => owner,
            Ok(None) => return,
            Err(error) => {
                self.server_tool_protocol_error = Some(error);
                return;
            }
        };
        if owner == ServerToolRouteOwner::Client {
            if server_tool_event_is_execution_evidence(event) {
                self.server_tool_client_owned_ids.insert(id.clone());
            }
            return;
        }
        if self.server_tool_client_owned_ids.contains(&id) {
            self.server_tool_protocol_error = Some(format!(
                "server tool call {id} changed execution owner from Client to Server"
            ));
            return;
        }

        // A terminal call id is monotonic for this physical exchange.  A
        // replayed start after completion is harmless and must not reopen the
        // call; a different payload is a protocol violation, not a new call.
        if self.server_tool_completed_ids.contains(&id) {
            if let Some(completed) = self.server_tool_completed_calls.get(&id)
                && completed_server_tool_start_conflicts(
                    completed,
                    &name,
                    &args,
                    parent_tool_use_id.as_deref(),
                )
            {
                self.server_tool_protocol_error = Some(format!(
                    "server tool call {id} replayed with a conflicting start payload"
                ));
            }
            return;
        }

        // A replayed/partial start updates the correlation record without
        // painting another row.  Edge starts never reach this point because
        // the server suppresses their progress events in the preferred
        // client-delivery topology, and the metadata guard remains defensive.
        if self.server_tool_calls.contains_key(&id) {
            if let Some(existing) = self.server_tool_calls.get_mut(&id) {
                if completed_server_tool_start_conflicts(
                    existing,
                    &name,
                    &args,
                    parent_tool_use_id.as_deref(),
                ) {
                    self.server_tool_protocol_error = Some(format!(
                        "server tool call {id} replayed with a conflicting active start payload"
                    ));
                    return;
                }
                // A replay may carry fields that were absent from the first
                // delivery, but it may not replace an established identity.
                // This is monotonic enrichment, not last-writer-wins state.
                if !server_tool_args_are_informative(&existing.args)
                    && server_tool_args_are_informative(&args)
                {
                    existing.args = args;
                }
                if existing.parent_tool_use_id.is_none() && parent_tool_use_id.is_some() {
                    existing.parent_tool_use_id = parent_tool_use_id;
                }
            }
            return;
        }

        let render_index = if self.render_policy.suppress_tool_ui() {
            None
        } else {
            Some(self.render().tool_start(&name, &args))
        };
        let description = self.render().format_tool_description(&name, &args);
        if name == "agent"
            && let Some(action) = agent_control_action(&args)
        {
            self.emit_stream_event(chat_stream::StreamEvent::AgentControlStarted {
                action: action.to_string(),
                label: agent_control_label(&args, description.clone()),
                tool_use_id: id.clone(),
                agent_id: agent_id_from_args(&args),
                fanout_slot: agent_fanout_slot_from_args(&args),
                fanout_title: agent_fanout_title_from_args(&args),
            })
            .await;
        }
        self.emit_stream_event(chat_stream::StreamEvent::ToolStarted {
            name: name.clone(),
            description,
            tool_use_id: id.clone(),
            parent_tool_use_id: parent_tool_use_id.clone(),
        })
        .await;
        self.server_tool_calls.insert(
            id,
            ServerToolCallState {
                name,
                args,
                render_index,
                parent_tool_use_id,
                owner,
            },
        );
    }

    async fn observe_server_tool_completion(&mut self, event: &Value) {
        // Completion identity is a protocol fact. Inferring it from there
        // being exactly one visible parent tool is unsafe: nested agent and
        // fanout events share this stream, so an identityless child terminal
        // could otherwise close the parent's only live cell as a false
        // failure. Old/partial events remain observable in the durable stream
        // but cannot mutate interactive lifecycle state without a call id.
        let id = server_tool_completion_id(event);
        let Some(id) = id else { return };
        let owner = match server_tool_event_owner(event) {
            Ok(Some(owner)) => owner,
            Ok(None) => {
                if !self.server_tool_calls.contains_key(&id) {
                    return;
                }
                ServerToolRouteOwner::Server
            }
            Err(error) => {
                self.server_tool_protocol_error = Some(error);
                return;
            }
        };

        if owner == ServerToolRouteOwner::Client {
            if self.server_tool_calls.contains_key(&id)
                || self.server_tool_completed_calls.contains_key(&id)
            {
                self.server_tool_protocol_error = Some(format!(
                    "server tool call {id} changed execution owner from Server to Client"
                ));
                return;
            }
            self.server_tool_client_owned_ids.insert(id);
            return;
        }
        if self.server_tool_client_owned_ids.contains(&id) {
            self.server_tool_protocol_error = Some(format!(
                "server tool call {id} changed execution owner from Client to Server"
            ));
            return;
        }

        // A terminal id is monotonic, but monotonic does not mean that every
        // replay is accepted.  Compare the typed outcome before ignoring an
        // already-completed id so two terminal owners cannot hide a
        // success->failure or failure->success conflict behind the TUI.
        if self.server_tool_completed_ids.contains(&id) {
            if let Some(expected) = self.server_tool_completed_terminals.get(&id) {
                let state = self.server_tool_completed_calls.get(&id);
                let output = server_tool_completion_output(event);
                let status = state
                    .map(|state| {
                        normalized_server_tool_completion_status(
                            &state.name,
                            &state.args,
                            event,
                            &output,
                        )
                    })
                    .unwrap_or_else(|| server_tool_completion_status(event));
                let tool = state
                    .map(|state| state.name.as_str())
                    .or_else(|| event.get("tool").and_then(Value::as_str))
                    .unwrap_or_default();
                let execution_fact = server_tool_terminal_execution_fact(event, tool, &output);
                if expected.status != status
                    || expected.output != output
                    || expected.execution_fact != execution_fact
                    || expected.disposition.as_ref() != event.get("disposition")
                {
                    self.server_tool_protocol_error = Some(format!(
                        "server tool call {id} replayed with a conflicting terminal outcome"
                    ));
                }
            }
            return;
        }
        if !server_tool_event_has_authoritative_route(event)
            && !self.server_tool_calls.contains_key(&id)
        {
            return;
        }
        let state = self.server_tool_calls.remove(&id).or_else(|| {
            server_tool_start_fields(event).map(|(_, name, args)| ServerToolCallState {
                name,
                args,
                render_index: None,
                parent_tool_use_id: None,
                owner,
            })
        });
        let Some(mut state) = state else {
            self.server_tool_completed_ids.remove(&id);
            return;
        };
        if !server_tool_args_are_informative(&state.args)
            && let Some((_, _, terminal_args)) = server_tool_start_fields(event)
            && server_tool_args_are_informative(&terminal_args)
        {
            state.args = terminal_args;
        }
        let output = server_tool_completion_output(event);
        // A fanout start can create children before its transport projection
        // has a usable receipt. Keep the original call live until registry
        // reconciliation publishes a typed result; otherwise this lossy SSE
        // observation wins the terminal race and leaves a false red card next
        // to successfully running/completed children.
        let authoritative =
            match server_tool_completion_is_authoritative(event, &state.name, &output) {
                Ok(authoritative) => authoritative,
                Err(error) => {
                    self.server_tool_protocol_error = Some(error);
                    self.server_tool_calls.insert(id, state);
                    return;
                }
            };
        if !authoritative {
            tracing::warn!(
                tool_call_id = %id,
                tool_name = %state.name,
                "deferred receipt-less control-tool terminal projection until registry reconciliation"
            );
            self.server_tool_completed_ids.remove(&id);
            self.server_tool_calls.insert(id, state);
            return;
        }
        let status =
            normalized_server_tool_completion_status(&state.name, &state.args, event, &output);
        let duration_ms = event
            .get("duration_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        self.server_tool_completed_calls
            .insert(id.clone(), state.clone());
        self.server_tool_completed_terminals.insert(
            id.clone(),
            ServerToolTerminalFingerprint {
                status: status.clone(),
                output: output.clone(),
                execution_fact: server_tool_terminal_execution_fact(event, &state.name, &output),
                disposition: event.get("disposition").cloned(),
            },
        );
        self.server_tool_completed_ids.insert(id.clone());
        if !self.render_policy.suppress_tool_ui() {
            if let Some(index) = state.render_index {
                self.render().tool_done(
                    index,
                    &state.name,
                    &state.args,
                    &status,
                    duration_ms,
                    &output,
                );
            } else {
                self.render().tool_done_inline(
                    &state.name,
                    &state.args,
                    &status,
                    duration_ms,
                    &output,
                );
            }
        }
        let description = self.render().format_tool_description_with_output(
            &state.name,
            &state.args,
            Some((&status, &output)),
        );
        let output_summary = self
            .render()
            .format_output_summary(&state.name, &output, &status)
            .map(|summary| summary.text);
        if state.name == "agent"
            && let Some(action) = agent_control_action(&state.args)
        {
            self.emit_stream_event(chat_stream::StreamEvent::AgentControlCompleted {
                action: action.to_string(),
                label: agent_control_label(&state.args, description.clone()),
                status: status.clone(),
                duration_ms,
                output: Some(tool_output_event_text(&state.name, &output)),
                tool_use_id: id.clone(),
                agent_id: agent_id_from_output(&output).or_else(|| agent_id_from_args(&state.args)),
            })
            .await;
        }
        let server_terminal = (status == "rejected"
            && event.get("disposition").and_then(Value::as_str) == Some("rejected")
            && event.get("executed").and_then(Value::as_bool) == Some(false)
            && event.get("terminal_event_type").and_then(Value::as_str)
                == Some("tool_call_rejected"))
        .then(|| {
            serde_json::json!({
                "disposition": "rejected",
                "executed": false,
                "terminal_event_type": "tool_call_rejected",
            })
        });
        let visible_output =
            (state.name != "memory").then(|| tool_output_event_text(&state.name, &output));
        self.emit_stream_event(chat_stream::StreamEvent::ToolCompleted {
            name: state.name,
            description,
            status,
            duration_ms,
            output_summary,
            output: visible_output,
            tool_use_id: id,
            parent_tool_use_id: state.parent_tool_use_id,
            server_terminal,
        })
        .await;
    }
}
impl CliSseEdgeHost<'_> {
    async fn compensate_non_file_effects(
        &mut self,
        tool: &str,
        args: &Value,
        fields: Option<&Map<String, Value>>,
    ) -> Option<Value> {
        let registry = astra_turn_core::tool::categories::registry();
        let may_mutate = registry.is_mutating_for(tool, Some(args))
            || (registry.is_read_only_for(tool, Some(args))
                && !registry.is_read_only_for_recovery(tool, Some(args)));
        if !may_mutate
            || fields.is_some_and(|fields| {
                fields.get("execution_started").and_then(Value::as_bool) == Some(false)
                    || fields.get("disposition").and_then(Value::as_str) == Some("rejected")
                    || (registry
                        .flags(tool)
                        .contains(astra_turn_core::tool::categories::ToolFlags::FILE_OP)
                        && fields
                            .get("workspace_mutation_applied")
                            .and_then(Value::as_bool)
                            == Some(false)
                        && fields
                            .get("workspace_mutation_partial")
                            .and_then(Value::as_bool)
                            != Some(true))
            })
        {
            return None;
        }
        let (turn, database_checkpoint, session_checkpoint) = self.non_file_rollback?;
        let database_changed = astra_turn_core::database_snapshots::journal_checkpoint(
            &self.executor.database_snapshot_journal,
        ) > database_checkpoint;
        let session_changed = self.executor.session_state_checkpoint() > session_checkpoint;
        if !database_changed && !session_changed {
            return None;
        }
        self.non_file_rollback = None;
        let mut outcomes = serde_json::Map::new();
        if database_changed {
            let executor = self.executor.clone();
            let args = serde_json::json!({"scope":"turn", "turn_index":turn, "database_after_sequence":database_checkpoint});
            let result =
                tokio::task::spawn_blocking(move || executor.rollback_database_snapshots(&args))
                    .await;
            let result = match result {
                Ok(output) => serde_json::from_str(&output)
                    .unwrap_or_else(|_| serde_json::json!({"success":false})),
                Err(_) => serde_json::json!({"success":false}),
            };
            outcomes.insert(
                "database".into(),
                serde_json::json!({
                    "success": result.get("success").and_then(Value::as_bool) == Some(true),
                }),
            );
        }
        if session_changed {
            let output = self.executor.rollback_session_state(&serde_json::json!({
                "scope":"turn", "turn_index":turn, "session_state_after_sequence":session_checkpoint,
            })).await;
            let result = serde_json::from_str(&output)
                .unwrap_or_else(|_| serde_json::json!({"success":false}));
            outcomes.insert(
                "session".into(),
                serde_json::json!({
                    "success": result.get("success").and_then(Value::as_bool) == Some(true),
                }),
            );
        }
        let success = outcomes
            .values()
            .all(|result| result.get("success").and_then(Value::as_bool) == Some(true));
        Some(serde_json::json!({"success":success, "outcomes":outcomes}))
    }

    fn mark_edge_auth_failure(&mut self, run_id: &str) {
        self.auth_failure = true;
        if self.callback_failure_run_id.is_none() {
            self.callback_failure_run_id = (!run_id.trim().is_empty()).then(|| run_id.to_string());
        }
        if let Some(token) = self.cancel_token {
            token.cancel();
        }
    }

    fn mark_edge_callback_failure(
        &mut self,
        summary: &str,
        run_id: &str,
        error: &astra_thin_client::ThinClientError,
    ) {
        if self.callback_failure.is_none() {
            let kind = edge_callback_error_kind(error);
            let message =
                edge_callback_detach_message(summary, &edge_callback_error_details(error));
            self.callback_failure = Some(astra_core::ClassifiedError::new(kind, message));
            self.callback_failure_run_id = (!run_id.trim().is_empty()).then(|| run_id.to_string());
        }
        if let Some(token) = self.cancel_token {
            token.cancel();
        }
    }

    fn record_tool_result_callback_failures<'a>(
        &mut self,
        failures: &[(String, String, astra_thin_client::ThinClientError)],
        outcomes: impl IntoIterator<Item = (&'a ToolBatchRequest, &'a str)>,
    ) {
        if failures.is_empty() {
            return;
        }
        // Only describe a local run when this exact failed callback has a matching outcome.
        let local_result = match failures {
            [(run, request, _)] => outcomes
                .into_iter()
                .find(|(call, _)| call.run_id == *run && call.request_id == *request),
            _ => None,
        };
        let priority = |kind| match kind {
            astra_core::ErrorKind::Auth => 3,
            astra_core::ErrorKind::ContractViolation => 2,
            astra_core::ErrorKind::DatabaseError => 1,
            _ => 0,
        };
        for (run_id, request_id, error) in failures {
            let auth = is_edge_auth_failure(error);
            let kind = if auth {
                self.mark_edge_auth_failure(run_id);
                astra_core::ErrorKind::Auth
            } else {
                edge_callback_error_kind(error)
            };
            if self
                .callback_failure
                .as_ref()
                .is_none_or(|old| priority(kind) > priority(old.kind))
                && !run_id.trim().is_empty()
            {
                self.callback_failure_run_id = Some(run_id.clone());
            }
            let failure = self.callback_failure.get_or_insert_with(|| {
                let summary =
                    tool_result_delivery_summary(error, local_result, failures.len() == 1);
                astra_core::ClassifiedError::new(
                    kind,
                    summary + crate::cli::ui_adapter::ERROR_DETAILS,
                )
            });
            if priority(kind) > priority(failure.kind) {
                failure.kind = kind;
                if auth {
                    failure
                        .message
                        .insert_str(0, &format!("{EDGE_AUTH_FAILURE_MESSAGE}\n"));
                }
            }
            let safe_run =
                astra_text_utils::credential_redaction::redact_credentials_for_display_streaming(
                    run_id,
                    usize::MAX,
                )
                .expect("unbounded callback identity projection")
                .0;
            let safe_request =
                astra_text_utils::credential_redaction::redact_credentials_for_display_streaming(
                    request_id,
                    usize::MAX,
                )
                .expect("unbounded callback identity projection")
                .0;
            let details = edge_callback_error_details(error);
            if !failure.message.ends_with('\n') {
                failure.message.push('\n');
            }
            failure.message.push_str(&format!(
                "run={safe_run:?}, request={safe_request:?}: {details}"
            ));
        }
        if let Some(token) = self.cancel_token {
            token.cancel();
        }
    }

    fn handle_post_approval_error(
        &mut self,
        run_id: &str,
        e: &astra_thin_client::ThinClientError,
    ) -> bool {
        if is_edge_auth_failure(e) {
            self.mark_edge_auth_failure(run_id);
            let details = edge_callback_error_details(e);
            if let Some(failure) = self.callback_failure.as_mut() {
                failure.message.push_str("\nApproval callback: ");
                failure.message.push_str(&details);
            } else {
                self.callback_failure = Some(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::Auth,
                    format!(
                        "{EDGE_AUTH_FAILURE_MESSAGE}{}Approval callback: {details}",
                        crate::cli::ui_adapter::ERROR_DETAILS
                    ),
                ));
            }
            true
        } else {
            self.mark_edge_callback_failure("The approval receipt is unconfirmed", run_id, e);
            false
        }
    }

    async fn resolve_edge_owner_bearer(&mut self) -> bool {
        let Some(owner) = self.owner_auth_snapshot.as_ref() else {
            return true; // A static bearer has no profile refresh authority.
        };
        if !owner.is_current() {
            return false;
        }
        let api = self.api.clone().without_bearer_provider();
        let Some(token) = session_runtime::owner_access_token(&api, owner, None).await else {
            return false;
        };
        if !owner.is_current() {
            return false;
        }
        self.token = token;
        true
    }

    async fn refresh_edge_token_after_401(&mut self) -> bool {
        // Fail closed unless a captured owner was admitted at construction and is
        // still the current login; never reselect current_profile or borrow another.
        let Some(owner) = self.owner_auth_snapshot.as_ref() else {
            return false;
        };
        if !owner.is_current() {
            return false;
        }
        // Detach any inherited bearer provider so it cannot override the
        // explicitly admitted owner token.
        let api = self.api.clone().without_bearer_provider();
        let Some(new_token) =
            session_runtime::owner_access_token(&api, owner, Some(self.token.as_str())).await
        else {
            return false;
        };
        if !owner.is_current() {
            return false;
        }
        self.token = new_token;
        true
    }

    fn tool_result_delivery_deadline(&self, request_id: &str) -> tokio::time::Instant {
        // A late attempt may retain an already-produced result, but its ACK
        // does not prove the Server's current model round consumed it.
        let now = tokio::time::Instant::now();
        let grace = astra_turn_core::edge_ledger::TOOL_RESULT_DELIVERY_GRACE;
        let deadline = self
            .tool_result_identities
            .get(request_id)
            .map_or(now + std::time::Duration::from_secs(60), |identity| {
                identity.execution_deadline_at + grace
            });
        deadline
            .max(now + grace)
            .min(now + astra_turn_core::edge_ledger::MAX_LEDGER_ENTRY_AGE)
    }

    /// Post a tool result and record failures immediately for non-rendering callers.
    async fn post_tool_result_with_auth_retry(
        &mut self,
        body: &astra_thin_client::ToolResultRequest,
        request: Option<&ToolBatchRequest>,
    ) -> Result<(), PostToolResultError> {
        match self.try_post_tool_result(body).await {
            Ok(()) => Ok(()),
            Err((result, error)) => {
                self.record_tool_result_callback_failures(
                    &[(body.run_id.clone(), body.request_id.clone(), error)],
                    request.map(|request| (request, body.status.as_str())),
                );
                Err(result)
            }
        }
    }

    // Keep the typed failure until its owner has published ordered events.
    async fn try_post_tool_result(
        &mut self,
        body: &astra_thin_client::ToolResultRequest,
    ) -> Result<(), (PostToolResultError, astra_thin_client::ThinClientError)> {
        let cancel = self.cancel_token.cloned();
        let outcome = AssertUnwindSafe(settle_after_cancel(
            self.post_tool_result_inner(body),
            cancel.as_ref(),
        ))
        .catch_unwind()
        .await;
        let reason = match outcome {
            Ok(Some(result)) => return result,
            Ok(None) => {
                "callback did not settle after interruption; server acknowledgement is unknown"
                    .into()
            }
            Err(payload) => format!(
                "callback panicked before acknowledgement; delivery outcome is unknown: {}",
                panic_payload_summary(payload.as_ref()),
            ),
        };
        let error = astra_thin_client::ThinClientError::CallbackTaskFailed(reason);
        let result = PostToolResultError::RequestFailed(edge_callback_error_details(&error));
        Err((result, error))
    }

    async fn post_tool_result_inner(
        &mut self,
        body: &astra_thin_client::ToolResultRequest,
    ) -> Result<(), (PostToolResultError, astra_thin_client::ThinClientError)> {
        let deadline = self.tool_result_delivery_deadline(&body.request_id);
        // Detach inherited bearer providers: the admitted owner is authoritative.
        let api = self.api.clone().without_bearer_provider();
        let (result, refreshed_token) = EdgeCallbackTarget {
            api,
            token: self.token.clone(),
            executor_id: self.executor_id.to_string(),
            owner: self.owner_auth_snapshot.clone(),
            cancel: self.cancel_token.cloned(),
            status_tx: self.stream_event_tx.clone(),
            status_reported: None,
        }
        .post(body, deadline)
        .await;
        let refreshed = refreshed_token.is_some();
        if let Some(token) = refreshed_token
            && self
                .owner_auth_snapshot
                .as_ref()
                .is_none_or(|owner| owner.is_current())
        {
            self.token = token;
        }
        match result {
            Ok(_) => Ok(()),
            Err(error) => {
                let auth_failure = is_edge_auth_failure(&error);
                let refresh_unconfirmed = matches!(
                    &error,
                    astra_thin_client::ThinClientError::CallbackAuthRefreshUnconfirmed(_)
                );
                let details = edge_callback_error_details(&error);
                let result = if auth_failure && (refreshed || refresh_unconfirmed) {
                    PostToolResultError::TerminalAuthFailure(details)
                } else if auth_failure {
                    PostToolResultError::AuthRefreshFailed
                } else {
                    PostToolResultError::RequestFailed(details)
                };
                Err((result, error))
            }
        }
    }

    fn edge_callback_target(&self) -> EdgeCallbackTarget {
        EdgeCallbackTarget {
            api: self.api.clone().without_bearer_provider(),
            token: self.token.clone(),
            executor_id: self.executor_id.to_string(),
            owner: self.owner_auth_snapshot.clone(),
            cancel: self.cancel_token.cloned(),
            status_tx: self.shared.stream_event_tx.clone(),
            status_reported: Some(Arc::new(std::sync::atomic::AtomicBool::new(false))),
        }
    }

    fn spawn_parallel_tool_result(
        &self,
        callbacks: &mut ParallelCallbacks,
        req: &ToolBatchRequest,
        outcome: &mut Arc<crate::edge_tools::ToolExecutionOutcome>,
        duration_ms: u64,
    ) {
        let outcome_mut = parallel_outcome_mut(outcome);
        let fields = Self::tool_result_fields_with_cli_runtime(
            &self.executor,
            &req.tool,
            outcome_mut.tool_result_fields.take(),
        );
        outcome_mut.tool_result_fields = Some(fields);
        callbacks.enqueue(QueuedParallelCallback {
            identity: self.tool_result_identity(&req.request_id),
            run_id: req.run_id.clone(),
            request_id: req.request_id.clone(),
            edge_agent_id: self.edge_agent_id.clone(),
            tool: req.tool.clone(),
            outcome: Arc::clone(outcome),
            duration_ms,
            // Freeze the existing delivery budget before any queue wait.
            deadline: self.tool_result_delivery_deadline(&req.request_id),
        });
    }

    fn observe_parallel_callback(
        &mut self,
        result: Result<ParallelCallbackResult, tokio::task::JoinError>,
        original_token: &str,
        failures: &mut ParallelCallbackFailures,
    ) {
        let previous_failures = failures.len();
        match result {
            Ok((run_id, (result, refreshed_token), request_id)) => {
                if let Some(refreshed_token) = refreshed_token
                    && self.token == original_token
                    && self
                        .owner_auth_snapshot
                        .as_ref()
                        .is_none_or(|owner| owner.is_current())
                {
                    self.token = refreshed_token;
                }
                if let Err(error) = result {
                    failures.push((run_id, request_id, error));
                }
            }
            Err(error) => {
                failures.push((
                    String::new(),
                    String::new(),
                    astra_thin_client::ThinClientError::CallbackTaskFailed(error.to_string()),
                ));
            }
        }
        if previous_failures == 0 && !failures.is_empty() {
            self.edge_stop.admission.cancel();
            let message =
                "A tool result could not be confirmed. Finishing work already in progress.";
            // A full diagnostic channel or stderr must not prevent already
            // started callbacks from settling. The final failure retains the
            // same details even when this provisional warning cannot be sent.
            let delivered = self.stream_event_tx.as_ref().is_some_and(|tx| {
                tx.try_send(chat_stream::StreamEvent::SystemWarning(message.to_owned()))
                    .is_ok()
            });
            if !delivered {
                let _ = crate::cli::stream::output_sink::try_write_stderr_line(message);
            }
        }
    }

    fn drain_parallel_callbacks(
        &mut self,
        tasks: &mut ParallelCallbacks,
        original_token: &str,
        failures: &mut ParallelCallbackFailures,
    ) {
        while let Some(result) = tasks.try_join_next() {
            self.observe_parallel_callback(result, original_token, failures);
        }
    }

    async fn deliver_tool_result(
        &mut self,
        tool: &str,
        body: &astra_thin_client::ToolResultRequest,
    ) -> Result<(), (PostToolResultError, astra_thin_client::ThinClientError)> {
        self.try_post_tool_result(body).await?;
        acknowledge_callback(|| {
            crate::cli::edge_lifecycle::record_completed_request(body.request_id.clone());
            self.executor
                .acknowledge_delivered_task_result(tool, body.tool_result_fields.as_ref());
        })
        .map_err(|error| {
            let result = PostToolResultError::RequestFailed(edge_callback_error_details(&error));
            (result, error)
        })
    }

    fn approval_was_superseded(&self, run_id: &str, request_id: &str) -> bool {
        self.superseded_approvals
            .get(run_id)
            .is_some_and(|requests| requests.contains(request_id))
    }

    fn settle_approval_conflict(
        &mut self,
        body: &astra_thin_client::ApprovalRespondRequest,
        error: &astra_thin_client::ThinClientError,
    ) -> Option<PostApprovalError> {
        if let Some((decision, resumed)) = recorded_approval_decision(error) {
            return Some(PostApprovalError::AlreadyRecorded(decision, resumed));
        }
        let astra_thin_client::ThinClientError::Api {
            status,
            body: response,
        } = error
        else {
            return None;
        };
        if *status != reqwest::StatusCode::CONFLICT
            || !serde_json::from_str::<Value>(response).is_ok_and(|value| {
                value.get("error_code").and_then(Value::as_str)
                    == Some(astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE)
            })
        {
            return None;
        }

        self.record_superseded_approval(&body.run_id, &body.request_id);
        Some(PostApprovalError::Superseded)
    }

    fn record_superseded_approval(&mut self, run_id: &str, request_id: &str) {
        self.cloud_pre_approved
            .remove(&(run_id.to_owned(), request_id.to_owned()));
        if !self
            .superseded_approvals
            .entry(run_id.to_owned())
            .or_default()
            .insert(request_id.to_owned())
        {
            return;
        }
        if let Some(sink) = &self.shared.stream_event_sink {
            sink.send(chat_stream::StreamEvent::SystemInfo(
                SUPERSEDED_APPROVAL_NOTICE.into(),
            ));
        }
        if self.shared.stream_event_tx.is_some() {
            *astra_core::sync_poison::recover_mutex_lock(
                &self.shared.pending_superseded_approval_notice,
            ) = true;
            self.shared.try_flush_superseded_approval_notice();
        } else if self.shared.stream_event_sink.is_none()
            && !self.shared.render_policy.suppress_headless()
        {
            crate::cli::stream::output_sink::queue_stderr_diagnostic(SUPERSEDED_APPROVAL_NOTICE);
        }
    }

    async fn apply_confirmed_approval(
        &mut self,
        session_id: &str,
        tool: &str,
        effect: Option<CloudApprovalEffect>,
    ) {
        match effect {
            Some(CloudApprovalEffect::Remember {
                action,
                args,
                match_target,
            }) => {
                if let Some(manager) = self.perm_manager.as_mut() {
                    apply_approval_memory_action(
                        manager,
                        action,
                        tool,
                        &args,
                        match_target.as_ref(),
                        self.shared.stream_event_tx.as_ref(),
                    );
                }
            }
            Some(CloudApprovalEffect::PlanReview { approved, mode })
                if self.executor.active_session_id().as_deref() == Some(session_id) =>
            {
                self.executor.apply_remote_plan_review(approved, mode).await;
            }
            Some(CloudApprovalEffect::PlanReview { .. }) | None => {}
        }
    }

    async fn reconcile_queued_approval(&mut self, receipt: CloudApprovalResolution) {
        let key = (receipt.run_id, receipt.request_id);
        let mut queued = self.queued_approvals.remove(&key);
        if let Some(queued) = queued.as_mut() {
            let matches = approval_decision_matches(&queued.approval.decision, &receipt.decision);
            let outcome = match receipt.disposition.as_str() {
                "resumed" if matches => chat_stream::ApprovalOutcome::Confirmed,
                "resumed" | "superseded" => chat_stream::ApprovalOutcome::Closed,
                _ => chat_stream::ApprovalOutcome::Unconfirmed,
            };
            if let Some(sender) = queued.approval.outcome.take() {
                let _ = sender.send(outcome);
            }
        }
        if receipt.disposition == "superseded" {
            self.record_superseded_approval(&key.0, &key.1);
            self.shared
                .pending_approval_supersessions
                .send_if_modified(|pending| pending.remove(&key));
        } else if let Some(queued) = queued
            && receipt.disposition == "resumed"
            && approval_decision_matches(&queued.approval.decision, &receipt.decision)
        {
            if queued.approval.decision != astra_thin_client::ApprovalDecision::Deny {
                self.cloud_pre_approved.insert(key);
            }
            self.apply_confirmed_approval(&queued.session_id, &queued.tool, queued.approval.effect)
                .await;
        }
    }

    fn bind_session(&mut self, session_id: &str) {
        if self.executor.active_session_id().as_deref() != Some(session_id) {
            self.executor.set_active_session_id(session_id.to_owned());
        }
        if let Some(manager) = self.perm_manager.as_mut() {
            manager.set_active_session_id(session_id);
        }
    }

    async fn post_approval_with_auth_retry(
        &mut self,
        body: &astra_thin_client::ApprovalRespondRequest,
    ) -> Result<ApprovalAcknowledgement, PostApprovalError> {
        let error = match self.api.post_approval_with_headers(body, &mut *self).await {
            Err(astra_thin_client::ThinClientError::CallbackOwnerUnconfirmed) => {
                self.mark_edge_auth_failure(&body.run_id);
                return Err(PostApprovalError::AuthRefreshFailed);
            }
            Ok(response) => return Ok(ApprovalAcknowledgement::from_response(&response)),
            Err(error) => error,
        };
        if let Some(settled) = self.settle_approval_conflict(body, &error) {
            return Err(settled);
        }
        if !is_edge_auth_failure(&error) {
            self.handle_post_approval_error(&body.run_id, &error);
            return Err(PostApprovalError::RequestFailed(
                edge_callback_error_details(&error),
            ));
        }
        if !self.refresh_edge_token_after_401().await {
            let error = if self
                .owner_auth_snapshot
                .as_ref()
                .is_some_and(|owner| !owner.is_current())
            {
                astra_thin_client::ThinClientError::callback_owner_unconfirmed(Some(error))
            } else {
                error
            };
            self.handle_post_approval_error(&body.run_id, &error);
            return Err(PostApprovalError::TerminalAuthFailure {
                previous: error,
                retry: None,
            });
        }

        let retry = match self.api.post_approval_with_headers(body, &mut *self).await {
            Ok(response) => return Ok(ApprovalAcknowledgement::from_response(&response)),
            Err(retry) => retry,
        };
        if let Some(settled) = self.settle_approval_conflict(body, &retry) {
            return Err(settled);
        }
        if self.handle_post_approval_error(&body.run_id, &retry) {
            if let Some(failure) = self.callback_failure.as_mut() {
                failure.message.push_str("\nInitial approval callback: ");
                failure
                    .message
                    .push_str(&edge_callback_error_details(&error));
            }
            Err(PostApprovalError::TerminalAuthFailure {
                previous: error,
                retry: Some(retry),
            })
        } else {
            Err(PostApprovalError::RequestFailed(format!(
                "{}; initial callback: {}",
                edge_callback_error_details(&retry),
                edge_callback_error_details(&error),
            )))
        }
    }

    fn tool_result_fields_with_cli_runtime(
        executor: &crate::edge_tools::ToolExecutor,
        tool: &str,
        fields: Option<Map<String, Value>>,
    ) -> Map<String, Value> {
        let mut fields = fields.unwrap_or_default();
        // MCP dispatch supplies the binding that admitted this invocation. A
        // failed reconnect may have removed that route from the live manager.
        fields
            .entry("runtime_environment_advertisement".to_string())
            .or_insert_with(|| {
                static REGISTRY: std::sync::OnceLock<astra_runtime_env::ToolRegistry> =
                    std::sync::OnceLock::new();
                let registry = REGISTRY.get_or_init(astra_runtime_env::ToolRegistry::builtins);
                let binding = executor.runtime_environment_binding_for_tool(tool, registry);
                serde_json::to_value(astra_runtime_env::RuntimeEnvironmentAdvertisement::new(
                    binding,
                ))
                .expect("CLI runtime environment advertisement serializes")
            });
        fields
    }

    fn tool_result_identity(&self, request_id: &str) -> Option<ToolResultIdentity> {
        self.tool_result_identities.get(request_id).cloned()
    }

    fn callback_tool_belongs_to_foreground(&self, request_id: &str) -> bool {
        self.last_bound_run_id
            .as_deref()
            .is_some_and(|root_run_id| {
                self.tool_result_identities
                    .get(request_id)
                    .is_some_and(|identity| {
                        !root_run_id.is_empty() && identity.run_id == root_run_id
                    })
            })
    }

    fn scoped_result_belongs_to_foreground(&self, result: &ScopedEdgeToolExecResult) -> bool {
        self.last_bound_run_id
            .as_deref()
            .is_some_and(|run_id| !run_id.is_empty() && run_id == result.run_id)
    }

    fn callback_delivery_closed(&self) -> bool {
        let session_admission_failed = self
            .request_session_execution_lease
            .as_ref()
            .is_some_and(|lease| lease.admit_edge_work().is_err());
        if session_admission_failed && let Some(cancel_token) = self.cancel_token {
            cancel_token.cancel();
        }
        self.auth_failure
            || self.callback_failure.is_some()
            || session_admission_failed
            || self.cancel_token.is_some_and(|token| token.is_cancelled())
    }

    fn edge_dispatch_stop_reason(&self) -> &'static str {
        if self
            .observer_failure
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
        {
            "Stream observer unavailable before tool dispatch; the tool was not executed"
        } else if self.edge_stop.admission.is_cancelled() {
            "Execution admission closed after the server run ended or a callback failed; the tool was not executed"
        } else {
            "Execution cancelled before tool dispatch"
        }
    }

    fn register_tool_result_identity(&mut self, request: &ToolBatchRequest) -> Result<(), String> {
        if self.executor_id.is_empty() {
            return Err("This model-only stream has no Edge executor".into());
        }
        if self.auth_failure || self.callback_failure.is_some() {
            return Err("Edge callback admission is closed".into());
        }
        let identity = ToolResultIdentity::from_batch_request(request);
        if self
            .tool_result_identities
            .get(&request.request_id)
            .is_some_and(|old| !old.same_wire_identity(&identity))
        {
            // No observation with this ID has an unambiguous owner now.
            self.tool_result_identities.remove(&request.request_id);
            let message = "Conflicting owner scope for an Edge tool request".to_string();
            self.mark_edge_callback_failure(
                "The tool request has conflicting owners",
                "",
                &astra_thin_client::ThinClientError::SseParse(message.clone()),
            );
            return Err(message);
        }
        if let Some(existing) = self.tool_result_identities.get_mut(&request.request_id) {
            // Replayed admission cannot extend a deadline already observed.
            existing.execution_deadline_at = existing
                .execution_deadline_at
                .min(identity.execution_deadline_at);
        } else {
            self.tool_result_identities
                .insert(request.request_id.clone(), identity);
        }
        Ok(())
    }

    fn journal_child_callback_observations<'result>(
        &self,
        results: impl IntoIterator<Item = &'result ScopedEdgeToolExecResult>,
        note: &str,
    ) {
        use astra_services::session_journal::{JournalWriter, journal_content_redact_enabled};
        let mut children = std::collections::BTreeMap::<_, Vec<_>>::new();
        for result in results {
            if self.scoped_result_belongs_to_foreground(result)
                || result.session_id.is_empty()
                || result.run_id.is_empty()
            {
                continue;
            }
            let mut record =
                astra_turn_core::headless_tool_journal::journal_record_scoped_edge_tool_result(
                    result,
                    self.owner_auth_snapshot
                        .as_ref()
                        .and_then(|owner| owner.server_account_id.as_deref()),
                );
            if journal_content_redact_enabled() {
                record.args_full = None;
                record.result_full = None;
                record.result_preview = None;
                record.error = None;
            } else {
                let mut args = result.args.clone();
                astra_text_utils::credential_redaction::redact_credentials_in_json(&mut args);
                record.args_full = Some(args.to_string());
            }
            children
                .entry((&result.session_id, &result.run_id))
                .or_default()
                .push(record);
        }
        for ((session_id, run_id), records) in children {
            // Preserve local observations without inventing Server settlement or
            // adding child calls to the foreground terminal's aggregate.
            let mut event = JournalEvent::sync_marker(Some(session_id), None, None, Some(note))
                .with_producer_scope(Some(run_id));
            event.metadata = Some(serde_json::json!({"source": "child_agent"}));
            event.tool_calls = Some(records);
            let writer = match self.owner_auth_snapshot.as_ref() {
                Some(owner) => JournalWriter::for_owner(&owner.owner_scope, session_id),
                None => JournalWriter::new(session_id),
            };
            if let Err(error) = writer.and_then(|writer| writer.append(&event)) {
                tracing::warn!(%session_id, %run_id, %error, "failed to retain child callback observations");
            }
        }
    }

    fn tool_result_request(
        &self,
        request_id: &str,
        status: String,
        output: String,
        duration_ms: u64,
        tool_result_fields: Option<Map<String, Value>>,
    ) -> Option<astra_thin_client::ToolResultRequest> {
        let identity = self.tool_result_identity(request_id)?;
        Some(astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: identity.session_id,
                run_id: identity.run_id,
                turn_chain_id: identity.turn_chain_id,
                request_id: identity.request_id,
                edge_agent_id: self.edge_agent_id.clone(),
                status,
                output,
                duration_ms,
                tool_result_fields,
            },
        ))
    }

    fn tool_completion_events(
        &self,
        req: &ToolBatchRequest,
        output: &str,
        status: &str,
        duration_ms: u64,
        fields: Option<&Map<String, Value>>,
    ) -> Vec<chat_stream::StreamEvent> {
        let mut events = Vec::new();
        if self.callback_tool_belongs_to_foreground(&req.request_id)
            && (self.stream_event_tx.is_some() || self.stream_event_sink.is_some())
        {
            let output_summary = self
                .render()
                .format_output_summary(&req.tool, output, status)
                .map(|summary| summary.text)
                .unwrap_or_default();
            let description = self.render().format_tool_description_with_output(
                &req.tool,
                &req.args,
                Some((status, output)),
            );
            if req.tool == "agent"
                && let Some(action) = agent_control_action(&req.args)
            {
                events.push(chat_stream::StreamEvent::AgentControlCompleted {
                    action: action.to_string(),
                    label: agent_control_label(&req.args, description.clone()),
                    status: status.to_string(),
                    duration_ms,
                    output: Some(tool_output_event_text(&req.tool, output)),
                    tool_use_id: req.request_id.clone(),
                    agent_id: agent_id_from_output(output)
                        .or_else(|| agent_id_from_args(&req.args)),
                });
            }
            if tool_completion_is_authoritative_with_fields(&req.tool, output, fields) {
                events.push(chat_stream::StreamEvent::ToolCompleted {
                    name: req.tool.clone(),
                    description,
                    status: status.to_string(),
                    duration_ms,
                    output_summary: if output_summary.is_empty() {
                        None
                    } else {
                        Some(output_summary)
                    },
                    output: (req.tool != "memory")
                        .then(|| tool_output_event_text(&req.tool, output)),
                    tool_use_id: req.request_id.clone(),
                    parent_tool_use_id: None,
                    server_terminal: None,
                });
            }
        }
        events
    }

    async fn finish_edge_tool_with_fields(
        &mut self,
        req: &ToolBatchRequest,
        output: String,
        tool_result_fields: Option<Map<String, Value>>,
        status: String,
        duration_ms: u64,
    ) -> EdgeToolExecResult {
        let status = edge_tool_terminal_status(&status, tool_result_fields.as_ref()).to_string();
        let request_id = req.request_id.as_str();
        let tool = req.tool.as_str();
        let args = &req.args;
        let (output, _) =
            astra_text_utils::credential_redaction::redact_credentials_for_display(&output);
        let events = self.tool_completion_events(
            req,
            &output,
            &status,
            duration_ms,
            tool_result_fields.as_ref(),
        );

        let tool_result_fields =
            Self::tool_result_fields_with_cli_runtime(&self.executor, tool, tool_result_fields);
        let result = EdgeToolExecResult {
            work_attribution: self
                .tool_result_identity(request_id)
                .and_then(|identity| identity.work_attribution),
            execution_completion: None,
            request_id: request_id.to_string(),
            tool: tool.to_string(),
            args: args.clone(),
            output: output.clone(),
            tool_result_fields: Some(tool_result_fields.clone()),
            status: status.clone(),
            duration_ms,
        };

        let body = self.tool_result_request(
            request_id,
            status,
            output,
            duration_ms,
            Some(tool_result_fields),
        );
        let shared = self.shared.clone();
        let publish = async move {
            for event in events {
                shared.emit_stream_event(event).await;
            }
        };
        let delivery = async {
            if let Some(body) = &body {
                self.deliver_tool_result(tool, body).await
            } else {
                tracing::error!(
                    request_id,
                    "cannot post edge tool result without scoped tool_request identity"
                );
                Ok(())
            }
        };
        let (_, delivery) = tokio::join!(publish, delivery);
        if let (Some(body), Err((_, error))) = (body, delivery) {
            self.record_tool_result_callback_failures(
                &[(body.run_id, body.request_id, error)],
                [(req, result.status.as_str())],
            );
        }
        result
    }

    async fn preflight_explicit_path_sandbox_expansion(
        &mut self,
        tool: &str,
        args: &serde_json::Value,
    ) -> Result<bool, String> {
        let mut expanded = false;
        for target in crate::sandbox_retry::explicit_file_tool_path_targets(tool, args) {
            expanded |= self
                .preflight_explicit_path_sandbox_expansion_target(&target)
                .await?;
        }
        Ok(expanded)
    }

    fn sandbox_expansion_scope(
        &self,
        tool: &str,
        args: &serde_json::Value,
        sandbox_msg: &str,
        outcome: &crate::edge_tools::ToolExecutionOutcome,
    ) -> Option<astra_sandbox::SandboxApprovalScope> {
        let scope = if tool == "bash" {
            outcome.sandbox_approval_scope.clone()?
        } else {
            let path = crate::sandbox_retry::sandbox_expand_dir_from_denial_or_workspace(
                args,
                sandbox_msg,
                &self.executor.effective_project_root(),
            )?;
            astra_sandbox::SandboxApprovalScope::for_existing_path(&path).ok()?
        };
        scope.verify().ok()?;
        Some(scope)
    }

    async fn preflight_explicit_path_sandbox_expansion_target(
        &mut self,
        target: &crate::sandbox_retry::ExplicitPathPreflightTarget,
    ) -> Result<bool, String> {
        let tool = target.tool.as_str();
        let Err(resolve_error) = self.executor.resolve_checked(&target.path) else {
            return Ok(false);
        };
        let Some(sandbox_msg) = crate::sandbox_retry::sandbox_denied_message(&resolve_error)
            .map(|message| message.into_owned())
        else {
            return Ok(false);
        };
        let Some(expand_dir) = crate::sandbox_retry::sandbox_expand_dir_from_pathish(&target.path)
        else {
            return Err(crate::sandbox_retry::sandbox_retry_no_expand_dir_output(
                tool,
                &sandbox_msg,
            ));
        };

        let scope = astra_sandbox::SandboxApprovalScope::for_existing_path(&expand_dir)
            .map_err(|error| format!("Error: {sandbox_msg} ({error})"))?;
        self.resolve_sandbox_expansion_approval(tool, &sandbox_msg, &scope)
            .await?;
        Ok(true)
    }

    async fn resolve_sandbox_expansion_approval(
        &mut self,
        tool: &str,
        sandbox_msg: &str,
        scope: &astra_sandbox::SandboxApprovalScope,
    ) -> Result<(), String> {
        if self.edge_stop.admission.is_cancelled()
            || self
                .effective_tool_cancel_token()
                .is_some_and(|token| token.is_cancelled())
            || self.stream_observer_error().is_some()
            || self
                .owner_auth_snapshot
                .as_ref()
                .is_some_and(|owner| !owner.is_current())
        {
            return Err(format!(
                "Error: {sandbox_msg} (sandbox expansion interrupted before commit)"
            ));
        }
        scope
            .verify()
            .map_err(|error| format!("Error: {sandbox_msg} ({error})"))?;
        let expand_dir = scope.path();
        let sandbox_tool_key = format!("sandbox_expand:{tool}");
        let guard_args = serde_json::json!({
            "reason": sandbox_msg,
            "directory": expand_dir.to_string_lossy(),
        });
        let decision = {
            let Some(pm) = self.perm_manager.as_mut() else {
                return Err(format!(
                    "Error: {sandbox_msg} (cannot ask to expand sandbox for {tool}: no permission manager configured)"
                ));
            };
            crate::tool_safety_guard::ToolSafetyGuard::check_request(
                Some(&mut **pm),
                &sandbox_tool_key,
                &guard_args,
            )
        };

        match decision {
            crate::cli::permission_manager::GateOutcome::Allow => self
                .executor
                .expand_approved_sandbox_scope(scope)
                .map(|_| ())
                .map_err(|error| format!("Error: {sandbox_msg} ({error})")),
            crate::cli::permission_manager::GateOutcome::Deny(reason) => Err(format!(
                "Error: {sandbox_msg} (sandbox expansion for {tool} denied: {reason})"
            )),
            crate::cli::permission_manager::GateOutcome::NeedApproval {
                tool: approval_tool,
                header,
                detail,
                reason,
            } => {
                let Some(tx) = &self.approval_request_tx else {
                    astra_core::agent_warn!(
                        "permission",
                        "Denied sandbox expansion {sandbox_tool_key}: approval prompt unavailable. reason={reason}"
                    );
                    let reason = if self.render_policy.is_silent() {
                        "approval required for an external path, but this run cannot ask for approvals in the current mode"
                    } else {
                        "approval required for an external path, but no approval prompt is available in this interface"
                    };
                    return Err(format!(
                        "Error: {sandbox_msg} (sandbox expansion for {tool} denied: {reason})"
                    ));
                };

                let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
                if let Err(error) = chat_stream::enqueue_interactive_request(
                    tx,
                    chat_stream::ApprovalRequest::bare(
                        approval_tool.clone(),
                        format!("🔒 {header}"),
                        detail,
                        reason,
                        guard_args.clone(),
                        resp_tx,
                    ),
                ) {
                    return Err(format!(
                        "Error: {sandbox_msg} (sandbox expansion for {tool} requires approval, but {error})"
                    ));
                }
                let execution_cancel = self.effective_tool_cancel_token();
                let response = self
                    .wait_for_approval_response(resp_rx, execution_cancel.as_ref())
                    .await;
                let response = match response {
                    Ok(response) => response,
                    Err(ApprovalWaitError::InterfaceUnavailable(error)) => {
                        return Err(format!(
                            "Error: {sandbox_msg} (approval unavailable: {error})"
                        ));
                    }
                    Err(ApprovalWaitError::ObserverUnavailable) => {
                        return Err(format!(
                            "Error: {sandbox_msg} (approval unavailable: stream observer closed)"
                        ));
                    }
                    Err(_) => {
                        return Err(format!(
                            "Error: {sandbox_msg} (sandbox expansion interrupted before a decision)"
                        ));
                    }
                };

                if response.is_approved() {
                    if self.edge_stop.admission.is_cancelled()
                        || self
                            .effective_tool_cancel_token()
                            .is_some_and(|token| token.is_cancelled())
                        || self.stream_observer_error().is_some()
                        || self
                            .owner_auth_snapshot
                            .as_ref()
                            .is_some_and(|owner| !owner.is_current())
                    {
                        return Err(format!(
                            "Error: {sandbox_msg} (sandbox expansion interrupted before commit)"
                        ));
                    }
                    self.executor
                        .expand_approved_sandbox_scope(scope)
                        .map_err(|error| format!("Error: {sandbox_msg} ({error})"))?;
                    let save_warning_tx = self.stream_event_tx.clone();
                    if let Some(pm) = self.perm_manager.as_mut() {
                        let workspace_untrusted = !pm.project_allow_rules_active();
                        let always_scope =
                            approval_default_always_scope(&approval_scope_context_for_tool(
                                &approval_tool,
                                &guard_args,
                                false,
                                workspace_untrusted,
                            ));
                        let selected_scope = response.always_scope(always_scope);
                        apply_approval_memory_action(
                            pm,
                            approval_memory_action(&response, always_scope, true),
                            &approval_tool,
                            &guard_args,
                            response.match_target(),
                            save_warning_tx.as_ref(),
                        );
                        if matches!(
                            selected_scope,
                            Some(
                                astra_turn_core::permission::scope::AllowScope::Project
                                    | astra_turn_core::permission::scope::AllowScope::RestOfSession
                                    | astra_turn_core::permission::scope::AllowScope::User
                            )
                        ) {
                            pm.trust_canonical_sandbox_root(expand_dir.to_path_buf());
                        }
                    }
                    Ok(())
                } else {
                    Err(format!(
                        "Error: {sandbox_msg} (sandbox expansion for {tool} denied: user denied)"
                    ))
                }
            }
        }
    }
    fn sync_permission_manager_session_id(&mut self) {
        let Some(session_id) = self.executor.active_session_id() else {
            return;
        };
        if let Some(pm) = self.perm_manager.as_mut() {
            pm.set_active_session_id(&session_id);
        }
    }

    fn sync_incremental_tool_result(&self, result: &EdgeToolExecResult) {
        let Some(incremental_state) = self.incremental_state.as_ref() else {
            return;
        };
        sync_incremental_tool_result_state(incremental_state, result);
    }

    async fn reject_transaction_batch(
        &mut self,
        requests: &[ToolBatchRequest],
    ) -> Vec<EdgeToolExecResult> {
        let target = self.edge_callback_target();
        let mut callbacks = ParallelCallbacks::new(target.clone(), Arc::clone(&self.executor));
        let mut failures = ParallelCallbackFailures::new();
        let mut outcomes = Vec::with_capacity(requests.len());
        for req in requests {
            let mut fields =
                Self::tool_result_fields_with_cli_runtime(&self.executor, &req.tool, None);
            for value in fields.values_mut() {
                astra_text_utils::credential_redaction::redact_credentials_in_json(value);
            }
            fields.extend(rejected_tool_result_fields());
            let mut outcome = Arc::new(crate::edge_tools::ToolExecutionOutcome {
                sandbox_approval_scope: None,
                output:
                    "Error: automatic rollback is unsupported; no tools in this batch were run."
                        .to_string(),
                tool_result_fields: Some(fields),
                is_error: true,
            });
            self.spawn_parallel_tool_result(&mut callbacks, req, &mut outcome, 0);
            outcomes.push(outcome);
        }
        // Settle every accepted rejection before a full observer can block.
        while let Some(result) = callbacks.join_next().await {
            self.observe_parallel_callback(result, &target.token, &mut failures);
        }
        let mut results = Vec::with_capacity(requests.len());
        for (req, outcome) in requests.iter().zip(outcomes) {
            let outcome = Arc::try_unwrap(outcome)
                .expect("all callback owners settled before building rejected results");
            let status = edge_tool_outcome_status(&outcome);
            for event in self.tool_completion_events(
                req,
                &outcome.output,
                status,
                0,
                outcome.tool_result_fields.as_ref(),
            ) {
                self.emit_stream_event(event).await;
            }
            results.push(EdgeToolExecResult {
                work_attribution: req.work_attribution.clone(),
                execution_completion: None,
                request_id: req.request_id.clone(),
                tool: req.tool.clone(),
                args: req.args.clone(),
                output: outcome.output,
                tool_result_fields: outcome.tool_result_fields,
                status: status.to_string(),
                duration_ms: 0,
            });
        }
        self.record_tool_result_callback_failures(
            &failures,
            requests
                .iter()
                .zip(results.iter().map(|result| result.status.as_str())),
        );
        results
    }
    fn effective_tool_cancel_token(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.active_execution_cancel
            .clone()
            .or_else(|| self.cancel_token.cloned())
    }

    fn pending_permission_selection(&self) -> bool {
        self.perm_manager.as_ref().is_some_and(|manager| {
            manager
                .permission_control_signal()
                .sender
                .borrow()
                .as_ref()
                .is_some_and(|(run_id, _)| {
                    Some(run_id.as_str()) == self.last_bound_run_id.as_deref()
                })
        })
    }

    async fn wait_for_permission_selection(&self) {
        let local = async {
            let Some(manager) = self.perm_manager.as_ref() else {
                return std::future::pending::<()>().await;
            };
            let mut signal = manager.permission_control_signal().sender.subscribe();
            loop {
                if self.pending_permission_selection() {
                    return;
                }
                if signal.changed().await.is_err() {
                    return std::future::pending::<()>().await;
                }
            }
        };
        let remote = async {
            let (Some(run_id), Some(session_id)) = (
                self.last_bound_run_id.as_deref(),
                self.executor.active_session_id(),
            ) else {
                return std::future::pending::<()>().await;
            };
            loop {
                // Cross-device requests have no local notification. Read only
                // two indexed control facts while an approval is open.
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                if let Ok(Ok(snapshot)) = tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    self.api.get_run_permission_mode(
                        Some(self.token.as_str()),
                        run_id,
                        &session_id,
                    ),
                )
                .await
                    && snapshot.requested.as_ref().is_some_and(|requested| {
                        self.last_permission_selection
                            .as_ref()
                            .is_none_or(|applied| applied.revision < requested.revision)
                    })
                {
                    return;
                }
            }
        };
        tokio::select! { _ = local => {}, _ = remote => {} }
    }

    /// Supersede only unstarted approval waits. A mode request never grants
    /// the waiting tool authority; the next model round captures the new policy.
    async fn wait_for_approval_response(
        &self,
        response: tokio::sync::oneshot::Receiver<chat_stream::ApprovalResponse>,
        cancel: Option<&tokio_util::sync::CancellationToken>,
    ) -> Result<chat_stream::ApprovalResponse, ApprovalWaitError> {
        tokio::select! {
            biased;
            _ = self.wait_for_permission_selection() => Err(ApprovalWaitError::PermissionModePending),
            _ = self.edge_stop.admission.cancelled() => Err(ApprovalWaitError::AdmissionClosed),
            _ = async { if let Some(cancel) = cancel { cancel.cancelled().await } else { std::future::pending::<()>().await } } => Err(ApprovalWaitError::AdmissionClosed),
            result = response => result.map_err(|_| ApprovalWaitError::InterfaceUnavailable(chat_stream::InteractiveRequestEnqueueError::Unavailable)),
            _ = async {
                if let Some(tx) = &self.stream_event_tx { tx.closed().await } else { std::future::pending::<()>().await }
            } => {
                self.fail_stream_observer(StreamObserverFailure::Closed);
                Err(ApprovalWaitError::ObserverUnavailable)
            },
        }
    }

    async fn resolve_cloud_approval_via_tui(
        &mut self,
        tool: &str,
        detail: Option<&str>,
        display_label: Option<&str>,
        approval_kind: astra_thin_client::ApprovalKind,
    ) -> Result<CloudApproval, ApprovalWaitError> {
        use crate::cli::chat_stream::ApprovalResponse;
        use astra_thin_client::ApprovalDecision;

        if self.pending_permission_selection() {
            return Err(ApprovalWaitError::PermissionModePending);
        }
        if self.edge_stop.admission.is_cancelled() {
            return Err(ApprovalWaitError::AdmissionClosed);
        }
        if self.stream_observer_error().is_some() {
            return Err(ApprovalWaitError::ObserverUnavailable);
        }

        // Plan review is a typed lifecycle interaction with four deliberate
        // outcomes, not an ordinary "allow this tool once" prompt. Route the
        // exact tool identity through the dedicated review surface and keep
        // semantic intent classification in the model/tool protocol.
        if tool == "exit_plan_mode" {
            let cancel = self.effective_tool_cancel_token();
            return Ok(
                match tokio::select! {
                    biased;
                    _ = self.wait_for_permission_selection() => return Err(ApprovalWaitError::PermissionModePending),
                    _ = self.edge_stop.admission.cancelled() => return Err(ApprovalWaitError::AdmissionClosed),
                    _ = async { if let Some(cancel) = &cancel { cancel.cancelled().await } else { std::future::pending::<()>().await } } => return Ok(ApprovalDecision::Deny.into()),
                    outcome = self.executor.resolve_exit_plan_mode_via_overlay(detail) => outcome,
                    _ = async {
                        if let Some(tx) = &self.stream_event_tx { tx.closed().await } else { std::future::pending::<()>().await }
                    } => {
                        self.fail_stream_observer(StreamObserverFailure::Closed);
                        return Err(ApprovalWaitError::ObserverUnavailable);
                    },
                } {
                    Ok((approved, mode)) => CloudApproval {
                        decision: if approved {
                            ApprovalDecision::Allow
                        } else {
                            ApprovalDecision::Deny
                        },
                        effect: Some(CloudApprovalEffect::PlanReview { approved, mode }),
                        outcome: None,
                    },
                    Err(error) => {
                        astra_core::agent_warn!(
                            "permission",
                            "Could not open plan review for server-owned run: {error}"
                        );
                        ApprovalDecision::Deny.into()
                    }
                },
            );
        }

        let protected_write = matches!(
            approval_kind,
            astra_thin_client::ApprovalKind::ProtectedBashWrite
        );
        if !protected_write
            && let Some(decision) = self.perm_manager.as_mut().and_then(|pm| {
                pm.preflight_cloud_approval_decision(
                    tool,
                    detail,
                    approval_kind,
                    // Silent is the normal TUI renderer policy. Only absence of
                    // the native approval sink makes this a headless preflight.
                    self.approval_request_tx.is_none(),
                )
            })
        {
            return Ok(decision.into());
        }

        let Some(tx) = &self.approval_request_tx else {
            astra_core::agent_warn!(
                "permission",
                "Auto-denied cloud approval for {tool}: no TUI approval sink installed"
            );
            return Ok(ApprovalDecision::Deny.into());
        };

        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        let header = format!("Cloud approval required: {tool}");
        let reason = if protected_write {
            "Review the full action in the transcript, then allow this protected write once."
                .to_string()
        } else if matches!(approval_kind, astra_thin_client::ApprovalKind::Explicit) {
            "This tool call requires approval before it can run.".to_string()
        } else {
            "Cloud approval required before this tool can run.".to_string()
        };
        let approval_args = approval_args_from_cloud_detail(tool, detail);
        let workspace_untrusted = self
            .perm_manager
            .as_ref()
            .is_some_and(|pm| !pm.project_allow_rules_active());
        let scope_ctx =
            approval_scope_context_for_tool(tool, &approval_args, false, workspace_untrusted);
        let always_scope = approval_default_always_scope(&scope_ctx);
        let mut metadata = crate::tui::approval::queue::ApprovalMetadata::default();
        if !protected_write {
            metadata.request_key = Some(
                astra_turn_core::approval_request_key::ApprovalRequestKey::new(
                    tool.to_string(),
                    std::env::current_dir().unwrap_or_default(),
                    &approval_args,
                    None,
                    uuid::Uuid::nil(),
                ),
            );
        }
        metadata.risk_tags = scope_ctx.risk_tags.clone();
        metadata.workspace_untrusted = scope_ctx.workspace_untrusted;
        metadata.is_compound_command = scope_ctx.is_compound_command;
        metadata.has_dynamic_eval = scope_ctx.has_dynamic_eval;
        metadata.unsafe_rule_shape = protected_write || scope_ctx.unsafe_rule_shape;
        if protected_write {
            metadata.review_details = Some(format!(
                "{}\n{}",
                display_label.unwrap_or("Protected workspace write"),
                detail.unwrap_or("")
            ));
        }
        if !protected_write {
            metadata.batch_group_key = Some(approval_batch_group_key(
                tool,
                &approval_args,
                &metadata.risk_tags,
            ));
        }
        if !protected_write
            && always_scope == astra_turn_core::permission::scope::AllowScope::Project
        {
            metadata.remember_preview = Some(approval_memory_preview(tool, &approval_args, None));
        }

        let preview = if protected_write {
            let label = display_label
                .unwrap_or("Protected workspace write")
                .replace('\n', " · ");
            let command = detail.unwrap_or("").chars().take(180).collect::<String>();
            Some(format!("{label}\n{command}"))
        } else {
            display_label.or(detail).map(ToString::to_string)
        };
        let (outcome, outcome_rx) = tokio::sync::oneshot::channel();
        let mut request = chat_stream::ApprovalRequest::bare(
            tool.to_string(),
            header,
            preview,
            reason,
            approval_args.clone(),
            resp_tx,
        );
        request.outcome_rx = Some(outcome_rx);
        request.metadata = Some(Box::new(metadata));
        if let Err(error) = chat_stream::enqueue_interactive_request(tx, request) {
            astra_core::agent_warn!(
                "permission",
                "Auto-denied cloud approval for {tool}: {error}"
            );
            return Err(ApprovalWaitError::InterfaceUnavailable(error));
        }

        let response = self
            .wait_for_approval_response(resp_rx, self.effective_tool_cancel_token().as_ref())
            .await?;

        let mut approval: CloudApproval = match response {
            ApprovalResponse::AllowOnce => ApprovalDecision::Allow.into(),
            ApprovalResponse::Deny => ApprovalDecision::Deny.into(),
            ApprovalResponse::AlwaysAllow if protected_write => ApprovalDecision::Deny.into(),
            ApprovalResponse::AlwaysAllow => {
                let action = approval_memory_action(&response, always_scope, true);
                let decision = match action {
                    ApprovalMemoryAction::RecordAllowSession
                    | ApprovalMemoryAction::PersistProjectRule
                    | ApprovalMemoryAction::PersistUserRule => ApprovalDecision::AllowSession,
                    _ => ApprovalDecision::Allow,
                };
                CloudApproval {
                    decision,
                    effect: Some(CloudApprovalEffect::Remember {
                        action,
                        args: approval_args,
                        match_target: response.match_target().cloned(),
                    }),
                    outcome: None,
                }
            }
        };
        approval.outcome = Some(outcome);
        Ok(approval)
    }

    async fn ask_user_via_tui(&mut self, args: &serde_json::Value) -> String {
        use crate::cli::chat_stream::{AskUserRequest, AskUserResponse};

        let prompt = match crate::edge_tools::parse_ask_user_prompt(args) {
            Ok(prompt) => prompt,
            Err(error) => return error,
        };
        let Some(tx) = &self.ask_user_request_tx else {
            return "Error: ask_user requires an interactive TUI prompt sink".to_string();
        };

        let request_id = format!("ask_{}", uuid::Uuid::now_v7().simple());
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        if let Err(error) = chat_stream::enqueue_interactive_request(
            tx,
            AskUserRequest {
                prompt: prompt.clone(),
                response_tx,
            },
        ) {
            return format!("Error: ask_user cannot open a prompt because {error}");
        }
        self.emit_stream_event(chat_stream::StreamEvent::AskUserPrompted {
            request_id: request_id.clone(),
            prompt: serde_json::json!({
                "source": "tui",
                "prompt": astra_tools::build_ask_user_prompt_telemetry(&prompt),
            }),
        })
        .await;

        if self.stream_observer_error().is_some() {
            return "Error: ask_user could not complete because the stream observer is unavailable"
                .into();
        }
        let cancel = self.effective_tool_cancel_token();
        let response = tokio::select! {
            biased;
            _ = async { if let Some(token) = &cancel { token.cancelled().await } else { std::future::pending::<()>().await } } => AskUserResponse::Cancelled,
            _ = self.edge_stop.foreground.cancelled() => AskUserResponse::Cancelled,
            r = response_rx => r.unwrap_or(AskUserResponse::Cancelled),
            _ = async { if let Some(tx) = &self.stream_event_tx { tx.closed().await } else { std::future::pending::<()>().await } } => {
                self.fail_stream_observer(StreamObserverFailure::Closed);
                return "Error: ask_user could not complete because the stream observer is unavailable".into();
            },
        };

        match response {
            AskUserResponse::Submitted(answers) => {
                self.emit_stream_event(chat_stream::StreamEvent::AskUserResolved {
                    request_id,
                    resolution: serde_json::json!({
                        "source": "tui",
                        "audit": astra_tools::build_ask_user_tool_call_audit(
                            &prompt,
                            "submitted",
                            Some(&answers),
                            None,
                        ),
                    }),
                })
                .await;
                answers.to_tool_result_value().to_string()
            }
            AskUserResponse::Cancelled => {
                let error = if self.edge_stop.foreground.is_cancelled() {
                    "Error: ask_user stopped because the run failed"
                } else {
                    "Error: ask_user was cancelled by the user"
                };
                self.emit_stream_event(chat_stream::StreamEvent::AskUserResolved {
                    request_id,
                    resolution: serde_json::json!({
                        "source": "tui",
                        "audit": astra_tools::build_ask_user_tool_call_audit(
                            &prompt,
                            "cancelled",
                            None,
                            Some(error),
                        ),
                    }),
                })
                .await;
                error.to_string()
            }
        }
    }
}

fn sync_incremental_accum_state(
    incremental_state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
    accum: &ChatTurnSseAccum,
) {
    if let Some(session_id) = accum.session_id.as_deref().filter(|sid| !sid.is_empty()) {
        incremental_state.set_session_id(session_id.to_string());
    }
    if let Some(run_id) = accum.run_id.as_deref().filter(|rid| !rid.is_empty()) {
        incremental_state.set_run_id(run_id.to_string());
    }
    incremental_state.observe_settled_root_terminal(accum);
    incremental_state.update_text(&accum.full_text);
    if let Some(summary) = accum.server_execution_summary.as_ref() {
        incremental_state.set_llm_rounds(summary.llm_rounds);
        incremental_state.set_tool_calls_count(summary.tool_calls_count);
        if let Some(frame) = summary.runtime_feedback.as_ref() {
            incremental_state.record_runtime_feedback(frame);
        }
        // The exact terminal aggregate closes the coverage ledger only after
        // its optional feedback has contributed run-total token usage.
        if let Some(coverage) = summary.token_usage_coverage {
            incremental_state.set_token_usage_coverage(coverage);
        }
    }
    // A server-owned terminal aggregate (or explicit run-total usage event)
    // must not be overwritten by the last physical request's context usage.
    // That request is useful for context-window display, but it is not the
    // cumulative snapshot needed by interruption recovery.
    let has_run_total = accum.usage_is_run_total
        || accum
            .server_execution_summary
            .as_ref()
            .is_some_and(|summary| {
                summary
                    .runtime_feedback
                    .as_ref()
                    .and_then(|frame| frame.run_usage)
                    .is_some()
            });
    if has_run_total {
        // Some servers expose run-total usage as a standalone `usage` event
        // without embedding it in runtime feedback. Preserve that aggregate
        // while still ignoring the stale `current_request_usage` projection.
        if accum.has_usage && accum.usage_is_run_total {
            incremental_state.merge_token_usage_lower_bound(
                accum.prompt_tokens,
                accum.completion_tokens,
                accum.cache_read_tokens,
                accum.cache_creation_tokens,
            );
        }
    } else if let Some(usage) = request_token_usage_from_accum(accum) {
        incremental_state.merge_token_usage_lower_bound(
            usage.fresh_input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens,
            usage.cache_creation_tokens,
        );
    }
}

fn sync_incremental_tool_result_state(
    incremental_state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
    result: &EdgeToolExecResult,
) {
    incremental_state.push_tool_record(
        astra_turn_core::headless_tool_journal::journal_record_edge_tool_result(result),
    );
    incremental_state.add_tool_used(&result.tool);
}

/// Admission belongs to each physical attempt. No approval or callback holds
/// a permit, and serial controls can still release work that owns capacity.
async fn execute_edge_attempt(
    executor: Arc<crate::edge_tools::ToolExecutor>,
    tool: String,
    args: Value,
    invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
    cancel: Option<tokio_util::sync::CancellationToken>,
    deadline: tokio::time::Instant,
    stop: EdgeStop,
) -> (crate::edge_tools::ToolExecutionOutcome, u64) {
    use crate::edge_tools::ToolExecutionOutcome;
    use astra_turn_core::parallel_tool_exec::{
        ToolPermitError, acquire_tool_permit, check_tool_admission, shared_tool_semaphore,
    };
    let rejected = |message: &str| {
        (
            ToolExecutionOutcome {
                tool_result_fields: Some(rejected_tool_result_fields()),
                ..ToolExecutionOutcome::error(message.to_owned())
            },
            0,
        )
    };
    let permit = if is_tool_concurrency_safe(&tool, Some(&args)) {
        tokio::select! {
            biased;
            _ = stop.admission.cancelled() => Err(ToolPermitError::AdmissionClosed),
            result = acquire_tool_permit(shared_tool_semaphore(), cancel.as_ref(), Some(deadline)) => result.map(Some),
        }
    } else {
        check_tool_admission(cancel.as_ref(), Some(deadline)).map(|_| None)
    };
    if stop.admission.is_cancelled() {
        return rejected(
            "Execution admission closed after the server run ended or a callback failed; this tool was not started",
        );
    }
    let _permit = match permit {
        Ok(permit) => permit,
        Err(ToolPermitError::AdmissionClosed) => {
            return rejected(
                "Global tool execution admission is closed; this tool was not started",
            );
        }
        Err(ToolPermitError::Cancelled) if tokio::time::Instant::now() < deadline => {
            let result = astra_tools::cancelled_tool_result(&tool, false);
            return (
                ToolExecutionOutcome {
                    tool_result_fields: result.metadata,
                    ..ToolExecutionOutcome::error(result.output)
                },
                0,
            );
        }
        Err(_) => return rejected(EDGE_EXECUTION_DEADLINE_UNCONFIRMED),
    };
    // Direct dispatch can pass the stream token itself. Never cancel it
    // when only this invocation needs to settle.
    let invocation_cancel = cancel
        .as_ref()
        .map(tokio_util::sync::CancellationToken::child_token)
        .unwrap_or_default();
    // Keep the executor's large future out of the enclosing SSE batch,
    // deadline and retry futures. Poll it here so cancellation and the
    // capacity permit still cover child and workspace settlement.
    let execution = Box::pin(execute_with_invocation_metadata_responsive(
        executor,
        tool,
        args,
        invocation,
        Some(invocation_cancel.clone()),
    ));
    // Only an outstanding invocation belongs to the failed inference. Once
    // it has returned a task handle, its user cancellation link stays live.
    let result = catch_tool_execution_panic(execution);
    tokio::pin!(result);
    tokio::select! {
        biased;
        outcome = &mut result => outcome,
        _ = stop.foreground.cancelled() => {
            invocation_cancel.cancel();
            result.await
        }
    }
}

async fn execute_server_budgeted(
    host: &mut CliSseEdgeHost<'_>,
    request: &ToolBatchRequest,
    decision: Option<crate::cli::permission_manager::GateOutcome>,
) -> EdgeToolExecResult {
    if host.should_abort_edge_work() {
        let mut result =
            request.rejected_result(&request.args, host.edge_dispatch_stop_reason().into());
        settle_unexecuted_server_tool_result(host, request, &mut result).await;
        return result;
    }
    let deadline_at = host
        .tool_result_identities
        .get(&request.request_id)
        .map_or(request.execution_deadline_at, |identity| {
            identity.execution_deadline_at
        });
    if tokio::time::Instant::now() >= deadline_at {
        let mut result =
            request.rejected_result(&request.args, EDGE_EXECUTION_DEADLINE_UNCONFIRMED.into());
        settle_unexecuted_server_tool_result(host, request, &mut result).await;
        return result;
    }
    let cancellation = host
        .cancel_token
        .map(tokio_util::sync::CancellationToken::child_token)
        .unwrap_or_default();
    host.active_execution_cancel = Some(cancellation.clone());
    let result = {
        // Keep the serial callback (including approvals and retries) out
        // of the batch future, including its early cancellation path.
        let mut execution = Box::pin(host.execute_single_tool(request, decision));
        tokio::select! {
            result = &mut execution => result,
            _ = tokio::time::sleep_until(deadline_at) => {
                cancellation.cancel();
                execution.as_mut().await
            }
        }
    };
    host.active_execution_cancel = None;
    result
}

/// Settle an invocation that was admitted by the server but intentionally never
/// started.  It must use the same authenticated callback path as an executed
/// tool, otherwise the server sees a misleading transport timeout.
async fn settle_unexecuted_server_tool_result(
    host: &mut CliSseEdgeHost<'_>,
    request: &ToolBatchRequest,
    result: &mut EdgeToolExecResult,
) {
    let fields = CliSseEdgeHost::tool_result_fields_with_cli_runtime(
        &host.executor,
        &result.tool,
        result.tool_result_fields.take(),
    );
    result.tool_result_fields = Some(fields.clone());
    if host.callback_delivery_closed() {
        return;
    }
    if let Some(body) = host.tool_result_request(
        &result.request_id,
        result.status.clone(),
        result.output.clone(),
        result.duration_ms,
        Some(fields),
    ) {
        if host
            .post_tool_result_with_auth_retry(&body, Some(request))
            .await
            .is_ok()
        {
            crate::cli::edge_lifecycle::record_completed_request(result.request_id.clone());
        }
    } else {
        tracing::error!(request_id = %result.request_id, "cannot post expired edge tool result without scoped identity");
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl SseStreamObserver for CliSseStreamHost<'_> {
    type Control = CliSseControl;

    fn cancelled_admission_grace(&self) -> std::time::Duration {
        self.observer.cancelled_admission_grace()
    }
    fn requires_sse_done(&self) -> bool {
        self.observer.requires_sse_done()
    }
    fn stream_observer_error(&self) -> Option<&'static str> {
        self.observer.stream_observer_error()
    }
    async fn on_accepted_sse_event(
        &mut self,
        event: &Value,
    ) -> Result<Option<Self::Control>, String> {
        if self.observer.last_bound_run_id.is_none() {
            self.observer
                .last_bound_run_id
                .clone_from(&self.edge.last_bound_run_id);
        }
        if self.observer.accepted_session_id.is_none() {
            self.observer.accepted_session_id = self.edge.executor.active_session_id();
        }
        self.observer.shared.has_permission_owner = self.edge.perm_manager.is_some();
        if let Some(control) = self.observer.on_accepted_sse_event(event).await? {
            self.edge.apply_control(control).await;
        }
        Ok(None)
    }
    async fn on_sse_done(&mut self, accum: &ChatTurnSseAccum) -> Result<(), String> {
        self.observer.on_sse_done(accum).await
    }
    async fn on_render_effects(&mut self, effects: Vec<SseRenderEffect>) {
        self.observer.on_render_effects(effects).await;
    }
    fn on_stream_complete(&mut self) {
        self.observer.on_stream_complete();
    }
    fn on_before_sse_read_loop(&mut self) {
        self.observer.on_before_sse_read_loop();
    }
    fn on_first_sse_frame(&mut self) {
        self.observer.on_first_sse_frame();
    }
    fn on_idle_tick(&mut self) {
        self.observer.on_idle_tick();
    }
    fn on_session_id(&mut self, session_id: &str) -> Option<Self::Control> {
        self.observer
            .on_session_identity(session_id, self.edge.last_bound_run_id.as_deref());
        if let Some(CliSseControl::Session(session_id)) = self.observer.on_session_id(session_id) {
            self.edge.bind_session(&session_id);
        }
        None
    }
    fn on_accum_update(&mut self, accum: &ChatTurnSseAccum) {
        self.observer.on_accum_update(accum);
        self.edge
            .last_bound_run_id
            .clone_from(&self.observer.last_bound_run_id);
    }
    fn on_agent_communication(&mut self, event: astra_turn_types::AgentCommunicationEvent) {
        self.observer.on_agent_communication(event);
    }
    async fn on_agent_live_event(
        &mut self,
        event: astra_turn_core::agent_live_event::AgentLiveEvent,
    ) {
        self.observer.on_agent_live_event(event).await;
    }
    async fn on_agent_live_gap(&mut self, gap: astra_turn_core::agent_live_event::AgentLiveGap) {
        self.observer.on_agent_live_gap(gap).await;
    }
}

impl<'a> SseStreamHost for CliSseStreamHost<'a> {
    type Observer = CliSseObserver<'a>;
    type Edge = CliSseEdgeHost<'a>;

    fn split(&mut self) -> (&mut Self::Observer, &mut Self::Edge) {
        let strict = self.observer.stream_json_exchange.is_some();
        self.observer.shared.strict_stream_json = strict;
        self.edge.shared.strict_stream_json = strict;
        (&mut self.observer, &mut self.edge)
    }
}

impl CliSseShared<'_> {
    fn stream_observer_error(&self) -> Option<&'static str> {
        if self
            .stream_event_tx
            .as_ref()
            .is_some_and(|tx| tx.is_closed())
        {
            self.fail_stream_observer(StreamObserverFailure::Closed);
        }
        StreamObserverFailure::from_raw(
            self.observer_failure
                .load(std::sync::atomic::Ordering::Acquire),
        )
        .map(StreamObserverFailure::code)
    }
}
#[async_trait::async_trait]
impl SseStreamObserver for CliSseObserver<'_> {
    type Control = CliSseControl;
    fn stream_observer_error(&self) -> Option<&'static str> {
        self.shared.stream_observer_error()
    }
    fn cancelled_admission_grace(&self) -> std::time::Duration {
        if self.incremental_state.is_some() {
            // The interactive owner still enforces its original ten-second
            // cancellation deadline, including admission and exact-run settle.
            crate::cli::stream::streaming_types::INTERACTIVE_CANCEL_TIMEOUT
        } else {
            std::time::Duration::ZERO
        }
    }

    fn requires_sse_done(&self) -> bool {
        self.stream_json_exchange.is_some()
    }

    async fn on_accepted_sse_event(
        &mut self,
        event: &Value,
    ) -> Result<Option<Self::Control>, String> {
        self.shared.try_flush_superseded_approval_notice();
        let mut control = None;
        if event.get("type").and_then(Value::as_str) == Some("approval_resolved")
            && let Ok(receipt) = serde_json::from_value::<CloudApprovalResolution>(event.clone())
        {
            if receipt.disposition == "superseded" {
                self.shared
                    .pending_approval_supersessions
                    .send_if_modified(|pending| {
                        pending.insert((receipt.run_id.clone(), receipt.request_id.clone()))
                    });
            }
            control = Some(CliSseControl::Approval(receipt));
        }
        if event.get("type").and_then(Value::as_str) == Some("run_model_outcome") {
            let run_id = event
                .get("run_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty());
            let session_id = event
                .get("session_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty());
            if run_id.is_none()
                || session_id.is_none()
                || self.last_bound_run_id.as_deref() != run_id
                || self.accepted_session_id.as_deref() != session_id
            {
                tracing::warn!("ignored model acknowledgement for another execution");
                return Ok(None);
            }
            let Some(outcome) = event.get("outcome").cloned().and_then(|value| {
                serde_json::from_value::<astra_turn_types::RunModelOutcome>(value).ok()
            }) else {
                tracing::warn!("ignored malformed model acknowledgement");
                return Ok(None);
            };
            if outcome.selection.revision < 0 || outcome.selection.request_id.is_empty() {
                tracing::warn!("ignored model acknowledgement with invalid identity");
                return Ok(None);
            }
            self.emit_stream_event(chat_stream::StreamEvent::RunModelOutcome {
                run_id: run_id.expect("validated run identity").to_owned(),
                session_id: session_id.expect("validated session identity").to_owned(),
                outcome,
            })
            .await;
        }
        if event.get("type").and_then(Value::as_str) == Some("tool_request") {
            let read_only_execution = match event.get("read_only_execution") {
                None => false,
                Some(Value::Bool(value)) => *value,
                Some(_) => {
                    return Err("tool_request read_only_execution must be a boolean".to_string());
                }
            };
            if read_only_execution
                && event
                    .get("request_id")
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty)
            {
                return Err("read-only tool_request omitted request_id".to_string());
            }
        }
        if event.get("type").and_then(Value::as_str) == Some("permission_mode_applied") {
            let data = event.get("data").unwrap_or(event);
            let session_id = data.get("session_id").and_then(Value::as_str);
            let run_id = data.get("run_id").and_then(Value::as_str);
            if run_id.is_none()
                || session_id.is_none()
                || self.last_bound_run_id.as_deref() != run_id
                || self.accepted_session_id.as_deref() != session_id
            {
                return Err("permission acknowledgement belongs to another execution".into());
            }
            let selection: astra_turn_types::RunPermissionModeSelection =
                serde_json::from_value(data.clone())
                    .map_err(|error| format!("invalid permission acknowledgement: {error}"))?;
            if selection.revision < 0 || selection.request_id.is_empty() {
                return Err("invalid permission revision or request identity".into());
            }
            if let Some(previous) = &self.last_permission_selection {
                if selection.revision < previous.revision {
                    return Ok(None);
                }
                if selection.revision == previous.revision {
                    return if selection == *previous {
                        Ok(None)
                    } else {
                        Err("conflicting permission acknowledgement revision".into())
                    };
                }
            }
            if !self.has_permission_owner {
                return Err("permission acknowledgement has no local policy owner".to_string());
            }
            self.last_permission_selection = Some(selection.clone());
            control = Some(CliSseControl::Permission {
                run_id: run_id.expect("validated run identity").to_string(),
                selection,
            });
        }
        if event.get("type").and_then(Value::as_str) == Some("runtime_feedback") {
            let frame: astra_turn_core::context_feedback::RuntimeFeedbackFrame =
                serde_json::from_value(
                    event
                        .get("runtime_feedback")
                        .cloned()
                        .ok_or_else(|| "runtime_feedback event omitted its frame".to_string())?,
                )
                .map_err(|error| format!("invalid runtime_feedback frame: {error}"))?;
            if !frame.is_valid()
                || self.accepted_session_id.as_deref() != Some(frame.identity.session_id.as_str())
                || self.last_bound_run_id.as_deref() != Some(frame.identity.run_id.as_str())
            {
                return Err(
                    "runtime_feedback frame did not match the accepted stream identity".to_string(),
                );
            }
            if let Some(incremental_state) = self.incremental_state.as_ref() {
                incremental_state.record_runtime_feedback(&frame);
            }
            self.emit_stream_event(chat_stream::StreamEvent::RuntimeFeedback(Box::new(frame)))
                .await;
        }
        if event.get("type").and_then(Value::as_str)
            == Some(astra_turn_types::EXPLAIN_ANALYZE_EVENT_TYPE)
        {
            let fact = explain_analyze_event_from_server_event(event).map_err(|error| {
                format!("contract_violation: invalid explain_analyze event: {error}")
            })?;
            self.emit_stream_observation(chat_stream::StreamEvent::ExplainAnalyze(fact))
                .await;
        }
        if event.get("type").and_then(Value::as_str) == Some("artifact_publication") {
            let outcome = astra_turn_types::ArtifactPublicationV1::from_wire(event)?;
            if self.last_bound_run_id.as_deref() != Some(outcome.run_id.as_str()) {
                return Err("artifact publication belongs to another run".to_string());
            }
            self.emit_reliable_stream_event(chat_stream::StreamEvent::ArtifactPublication(outcome))
                .await;
        }
        if self.explain_analyze_enabled
            && event.get("type").and_then(Value::as_str) == Some("stream_gap")
            && event
                .get("explain_analyze_recovered")
                .and_then(Value::as_bool)
                != Some(true)
        {
            self.emit_stream_observation(chat_stream::StreamEvent::ExplainAnalyzeGap)
                .await;
        }
        if let Some(update) = work_task_board_update_from_server_event(event) {
            // This is a durable lifecycle edge, so use the backpressured
            // stream path rather than best-effort progress forwarding.
            self.emit_stream_event(chat_stream::StreamEvent::WorkTaskBoardUpdate(update))
                .await;
        }
        if let Err(error) = self.validate_server_tool_event_owner(event) {
            return Err(format!("contract_violation: {error}"));
        }
        // Server-owned tools are already executed by the server.  Project
        // their lifecycle into the same terminal/stream surface as local
        // tools, but never render edge-owned events a second time: edge
        // execution already goes through `execute_tool` below.
        match event.get("type").and_then(Value::as_str) {
            Some("tool_call" | "tool_call_start" | "tool_transport_started") => {
                self.observe_server_tool_start(event).await;
                if let Some(error) = self.server_tool_protocol_error.take() {
                    return Err(format!("contract_violation: {error}"));
                }
            }
            // Transport completion/failure is observational route telemetry;
            // it is not the canonical tool terminal.  Runtime routes emit
            // that event before the richer `tool_call_end` receipt, so only
            // the latter may close the TUI correlation and terminal
            // fingerprint.
            Some("tool_call_end") => {
                self.observe_server_tool_completion(event).await;
                if let Some(error) = self.server_tool_protocol_error.take() {
                    return Err(format!("contract_violation: {error}"));
                }
            }
            _ => {}
        }
        // Read the process sink with cheap atomics around the optional
        // stream-json write. A transition Open -> Closed/Failed proves this
        // accepted event's output operation owns the failure; an already
        // non-open state proves the earlier renderer in the same event owns
        // it. Ordinary open events never pay an isatty syscall.
        let stdout_before = crate::cli::stream::output_sink::stdout_state();
        let stream_json_result = match self.stream_json_exchange.as_mut() {
            Some(exchange) => exchange.accepted_event(event).await,
            None => Ok(()),
        };
        let stdout_after = crate::cli::stream::output_sink::stdout_state();
        let output_failure = match (stdout_before, stdout_after) {
            (
                crate::cli::stream::output_sink::StdoutState::Open,
                crate::cli::stream::output_sink::StdoutState::Open,
            ) => None,
            (_, crate::cli::stream::output_sink::StdoutState::Closed) => {
                Some(crate::cli::stream::streaming_types::OutputTransportFailure::Closed)
            }
            (_, crate::cli::stream::output_sink::StdoutState::Failed) => {
                Some(crate::cli::stream::streaming_types::OutputTransportFailure::Failed)
            }
            _ => None,
        };
        if let Some(output_failure) = output_failure
            && !std::io::IsTerminal::is_terminal(&std::io::stdout())
        {
            let Some(output_failure) = terminal_output_failure_for_event(
                self.hard_failure_before_output,
                Some(output_failure),
            ) else {
                // The accepted model/protocol event is already the terminal
                // cause. Continue consuming its durable terminal rather than
                // replacing it with a coincident downstream pipe closure.
                return Ok(None);
            };
            self.output_transport_failure = Some(output_failure);
            return Err(output_failure.message().to_string());
        }
        stream_json_result.map(|()| control)
    }

    async fn on_sse_done(&mut self, accum: &ChatTurnSseAccum) -> Result<(), String> {
        // `[DONE]` is not a terminal event. A server-owned start must already
        // have an exact terminal owner before the exchange can be accepted;
        // silently clearing this map would turn a broken lifecycle into a
        // successful TUI/CLI response and hide the same defect Harbor catches.
        let unresolved = unresolved_server_tool_call_ids(&self.server_tool_calls);
        if !unresolved.is_empty() {
            return Err(format!(
                "contract_violation: SSE completed with unresolved server-owned tool calls: {}",
                unresolved.join(", ")
            ));
        }
        // The accumulator is the canonical source for Explain Analyze. Emit
        // one bounded repair snapshot after `[DONE]` has been observed and
        // before the exchange/settlement boundary. Live fact events remain
        // non-blocking, while this snapshot is retained outside that lossy
        // lane until the consumer can apply the complete set.
        if self.explain_analyze_enabled
            && (self.explain_analyze_observer_gap
                || !accum.explain_analyze_events.is_empty()
                || accum.explain_analyze_degraded)
        {
            self.emit_reliable_stream_event(chat_stream::StreamEvent::ExplainAnalyzeSnapshot {
                events: accum.explain_analyze_events.clone(),
                delivery_degraded: accum.explain_analyze_degraded,
            })
            .await;
        }
        let result = match self.stream_json_exchange.as_mut() {
            Some(exchange) => exchange.finish(accum),
            None => Ok(()),
        };
        if result.is_ok() {
            // Snapshot precedes publication so a TUI repairs its graph before
            // rendering the artifact notice. Each slot remains independent if
            // the channel has no room for both values.
            Self::try_flush_reliable_stream_event_slot(
                self.shared.stream_event_tx.as_ref(),
                &mut self.pending_explain_analyze_snapshot,
            );
            if self.pending_explain_analyze_snapshot.is_none() {
                // The canonical snapshot has entered the consumer queue (or
                // the direct stream path had no retained slot), so this
                // physical exchange's observer gap is now repairable.
                self.explain_analyze_observer_gap = false;
            }
            Self::try_flush_reliable_stream_event_slot(
                self.shared.stream_event_tx.as_ref(),
                &mut self.pending_reliable_stream_event,
            );
            // State is scoped to one physical SSE exchange and may be cleared
            // only after the exchange's terminal contract has been validated.
            self.server_tool_calls.clear();
            self.server_tool_completed_ids.clear();
            self.server_tool_completed_calls.clear();
            self.server_tool_client_owned_ids.clear();
            self.server_tool_completed_terminals.clear();
            self.server_tool_protocol_error = None;
        }
        result
    }

    fn on_before_sse_read_loop(&mut self) {
        self.try_emit_stream_event(chat_stream::StreamEvent::WaitingForModel);
        if self.render_policy.is_silent() {
            return;
        }
        self.render().start_waiting_for_model();
    }

    fn on_first_sse_frame(&mut self) {
        self.try_emit_stream_event(chat_stream::StreamEvent::ModelResponding);
        // Don't stop the TTFT spinner here — the first SSE frame is often
        // metadata (session_info, usage) not visible content.  Let the
        // spinner run until actual thinking/text arrives, which will
        // dismiss it via StartThinkingSpinner or StopThinkingSpinner.
    }

    fn on_idle_tick(&mut self) {
        if self.render_policy.is_silent() {
            return;
        }
        self.render().tick_thinking_pane();
    }

    fn on_session_identity(&mut self, session_id: &str, run_id: Option<&str>) {
        if let Some(lease) = self.request_session_execution_lease.as_ref()
            && lease.bind(session_id).is_err()
            && (self.last_bound_run_id.is_some() || run_id.is_some_and(|id| !id.trim().is_empty()))
            && let Some(cancel_token) = self.cancel_token
        {
            cancel_token.cancel();
        }
    }

    fn on_session_id(&mut self, session_id: &str) -> Option<Self::Control> {
        self.accepted_session_id = Some(session_id.to_string());
        self.pending_session_binding = Some(session_id.into());
        Some(CliSseControl::Session(session_id.to_string()))
    }

    fn on_foreground_failure(&mut self) {
        self.edge_stop.foreground.cancel();
    }

    fn on_edge_admission_closed(&mut self) {
        self.edge_stop.admission.cancel();
    }

    fn on_accum_update(&mut self, accum: &ChatTurnSseAccum) {
        self.hard_failure_before_output |= accum.error_kind.is_some();
        self.sync_incremental_accum(accum);
        if let Some(run_id) = accum
            .run_id
            .as_deref()
            .map(str::trim)
            .filter(|run_id| !run_id.is_empty())
        {
            match self.last_bound_run_id.as_deref() {
                None => {
                    self.last_bound_run_id = Some(run_id.to_string());
                    self.pending_run_binding = Some(run_id.to_string());
                }
                Some(bound) if bound != run_id => {
                    tracing::warn!(
                        bound_run_id = bound,
                        conflicting_run_id = run_id,
                        "ignored conflicting durable run identity on one accepted stream"
                    );
                }
                Some(_) => {}
            }
        }
        if self
            .request_session_execution_lease
            .as_ref()
            .is_some_and(|lease| lease.failure().is_some())
            && self.last_bound_run_id.is_some()
            && let Some(cancel_token) = self.cancel_token
        {
            cancel_token.cancel();
        }
        if accum.system_prompt_tokens != self.last_context_system_prompt_tokens {
            if let Some(tokens) = accum.system_prompt_tokens {
                self.try_emit_stream_event(chat_stream::StreamEvent::ContextSystemPromptTokens(
                    tokens,
                ));
            }
            self.last_context_system_prompt_tokens = accum.system_prompt_tokens;
        }

        let server_policy = server_context_window_policy_from_accum(accum);
        if let Some((raw_window_tokens, usable_input_tokens)) = server_policy
            && server_policy != self.last_context_window_policy
        {
            self.try_emit_stream_event(chat_stream::StreamEvent::ContextWindowPolicy {
                raw_window_tokens,
                usable_input_tokens,
            });
            self.last_context_window_policy = server_policy;
        }

        let estimate = accum
            .context_manifest_trace
            .as_ref()
            .and_then(astra_turn_core::context_assembly_trace::server_context_window_estimate);
        let estimate_changed = estimate != self.last_server_context_estimate;
        if estimate_changed {
            if let Some(estimate) = estimate {
                self.executor
                    .set_budget_pressure(budget_pressure_for_input_estimate(
                        estimate.used_tokens,
                        estimate.limit_tokens,
                    ));
                self.try_emit_stream_event(chat_stream::StreamEvent::ContextWindowEstimated(
                    estimate,
                ));
            }
            self.last_server_context_estimate = estimate;
        }

        let measured = accum.measured_request_input_tokens();
        if Some(measured) != self.last_context_window_measured
            || (estimate.is_some() && measured.is_some() && estimate_changed)
        {
            self.try_emit_stream_event(chat_stream::StreamEvent::ContextWindowMeasured(measured));
            self.last_context_window_measured = Some(measured);
        }
        let request_usage = request_token_usage_from_accum(accum);
        if Some(request_usage) != self.last_request_token_usage {
            self.try_emit_stream_event(chat_stream::StreamEvent::RequestTokenUsage(request_usage));
            self.last_request_token_usage = Some(request_usage);
        }
    }

    fn on_agent_communication(&mut self, event: astra_turn_types::AgentCommunicationEvent) {
        self.try_emit_stream_event(chat_stream::StreamEvent::AgentCommunication(event));
    }

    async fn on_agent_live_event(
        &mut self,
        event: astra_turn_core::agent_live_event::AgentLiveEvent,
    ) {
        if event.requires_ordered_delivery() {
            self.emit_stream_event(chat_stream::StreamEvent::AgentLive(event))
                .await;
            return;
        }
        if let Some(tx) = &self.stream_event_tx {
            let sent = tx.capacity() > RELIABLE_STREAM_EVENT_RESERVE
                && tx
                    .try_send(chat_stream::StreamEvent::AgentLive(event.clone()))
                    .is_ok();
            if !sent {
                // A sampled live delta is recoverable only if this consumer
                // learns which durable run needs reconciliation.
                self.emit_stream_channel_event(chat_stream::StreamEvent::AgentLiveGap(
                    astra_turn_core::agent_live_event::AgentLiveGap {
                        run_id: event.run_id.clone(),
                        agent_id: event.agent_id.clone(),
                        dropped_event_count: 1,
                    },
                ))
                .await;
            }
        }
        if let Some(sink) = &self.stream_event_sink {
            sink.send(chat_stream::StreamEvent::AgentLive(event));
        }
    }

    async fn on_agent_live_gap(&mut self, gap: astra_turn_core::agent_live_event::AgentLiveGap) {
        self.emit_stream_event(chat_stream::StreamEvent::AgentLiveGap(gap))
            .await;
    }

    async fn on_render_effects(&mut self, effects: Vec<SseRenderEffect>) {
        if let Some(session_id) = self.pending_session_binding.take() {
            self.emit_stream_event(chat_stream::StreamEvent::SessionBound(session_id))
                .await;
        }
        if let Some(run_id) = self.pending_run_binding.take() {
            self.emit_stream_event(chat_stream::StreamEvent::RunBound(run_id))
                .await;
        }
        // Forward to stream event channel (even when quiet/suppress are on)
        if self.stream_event_tx.is_some() || self.stream_event_sink.is_some() {
            use crate::cli::chat_stream::StreamEvent;
            for effect in &effects {
                let ev = match effect {
                    SseRenderEffect::SystemWarning(message) => {
                        Some(StreamEvent::SystemWarning(message.clone()))
                    }
                    SseRenderEffect::RuntimeWait { waiting } => {
                        Some(StreamEvent::RuntimeWait { waiting: *waiting })
                    }
                    SseRenderEffect::GuidanceDisposition { intent, status } => {
                        guidance_disposition_event(intent.clone(), *status)
                    }
                    SseRenderEffect::StreamText {
                        model_item_id,
                        text: s,
                    } if !s.is_empty() => Some(StreamEvent::Token {
                        model_item_id: model_item_id.clone(),
                        text: s.clone(),
                    }),
                    SseRenderEffect::StartThinkingSpinner => Some(StreamEvent::Thinking(true)),
                    SseRenderEffect::StopThinkingSpinner => Some(StreamEvent::Thinking(false)),
                    SseRenderEffect::ThinkingPreviewChunk {
                        model_item_id,
                        text: s,
                    } if !s.is_empty() => Some(StreamEvent::ThinkingChunk {
                        model_item_id: model_item_id.clone(),
                        text: s.clone(),
                    }),
                    _ => None,
                };
                if let Some(ev) = ev {
                    if matches!(
                        ev,
                        StreamEvent::SystemWarning(_)
                            | StreamEvent::UserIntentApplied { .. }
                            | StreamEvent::UserIntentReturned { .. }
                    ) {
                        // Preserve control updates when the interactive queue is full.
                        self.emit_stream_event(ev).await;
                    } else {
                        self.emit_stream_observation(ev).await;
                    }
                }
            }
        }

        let policy = self.render_policy;
        if !policy.is_silent() {
            for effect in &effects {
                if let SseRenderEffect::RuntimeWait { waiting } = effect {
                    render_runtime_wait_observation(*waiting);
                }
            }
            for effect in &effects {
                if let SseRenderEffect::SystemWarning(message) = effect {
                    eprintln!("{}", message.as_str().yellow());
                }
            }
        }
        match policy {
            RenderPolicy::Silent => return,
            RenderPolicy::FinalOnly => {
                // Suppress StreamText but still render thinking preview
                // (spinner + reasoning chunks) so the user sees progress.
                for effect in &effects {
                    match effect {
                        SseRenderEffect::StartThinkingSpinner => self.render().start_thinking(),
                        SseRenderEffect::StopThinkingSpinner => self.render().stop_thinking(),
                        SseRenderEffect::ThinkingPreviewChunk { text: s, .. } => {
                            self.render().push_thinking_preview_chunk(s);
                        }
                        SseRenderEffect::StreamText { .. }
                        | SseRenderEffect::SystemWarning(_)
                        | SseRenderEffect::RuntimeWait { .. }
                        | SseRenderEffect::GuidanceDisposition { .. } => {} // suppressed or already rendered
                    }
                }
                return;
            }
            RenderPolicy::PlanDecompose | RenderPolicy::Stream => {}
        }

        let mut i = 0usize;
        while i < effects.len() {
            match &effects[i] {
                SseRenderEffect::SystemWarning(_)
                | SseRenderEffect::RuntimeWait { .. }
                | SseRenderEffect::GuidanceDisposition { .. } => {
                    i += 1;
                }
                SseRenderEffect::StopThinkingSpinner => {
                    // `text_delta` emits Stop then StreamText; in plan-only mode we stream the
                    // assistant body into the reasoning viewport — skipping Stop avoids clearing
                    // the pane on every token.
                    let skip = policy == RenderPolicy::PlanDecompose
                        && i + 1 < effects.len()
                        && matches!(&effects[i + 1], SseRenderEffect::StreamText { .. });
                    if !skip {
                        self.render().stop_thinking();
                    }
                    i += 1;
                }
                SseRenderEffect::StreamText { .. } => {
                    if policy == RenderPolicy::PlanDecompose {
                        // Plan decompose mode: don't show the raw JSON body in
                        // the thinking preview.  Only genuine <thinking> content
                        // (via ThinkingPreviewChunk) should appear there.
                        i += 1;
                        continue;
                    }
                    // The accumulator is the authoritative final-text carrier.
                    // StreamText is deliberately not rendered here: tool turns
                    // may replace the draft and final answer publication is
                    // owned by the outer turn loop.
                    i += 1;
                    continue;
                }
                SseRenderEffect::StartThinkingSpinner => {
                    self.render().start_thinking();
                    i += 1;
                }
                SseRenderEffect::ThinkingPreviewChunk { text: s, .. } => {
                    self.render().push_thinking_preview_chunk(s);
                    i += 1;
                }
            }
        }
    }

    fn on_stream_complete(&mut self) {
        self.render().stop_thinking();
    }
}

impl CliSseEdgeHost<'_> {
    async fn execute_single_tool(
        &mut self,
        request: &ToolBatchRequest,
        prechecked: Option<crate::cli::permission_manager::GateOutcome>,
    ) -> EdgeToolExecResult {
        let request_id = request.request_id.as_str();
        let tool = request.tool.as_str();
        let args = &request.args;
        self.sync_permission_manager_session_id();

        let foreground_wait_epoch = matches!(tool, "bash" | "task_output").then(|| {
            self.executor
                .foreground_wait_control
                .invocation_epoch(self.batch_epoch)
        });

        // Child tool detail already arrives through the canonical AgentLive
        // lane. Only an exact root callback can also be foreground UI.
        let tool_description = self.render().format_tool_description(tool, args);
        let visible_foreground = self.callback_tool_belongs_to_foreground(request_id)
            && (self.shared.stream_event_tx.is_some() || self.shared.stream_event_sink.is_some());
        if visible_foreground {
            if tool == "agent"
                && let Some(action) = agent_control_action(args)
            {
                self.emit_stream_event(chat_stream::StreamEvent::AgentControlStarted {
                    action: action.to_string(),
                    label: agent_control_label(args, tool_description.clone()),
                    tool_use_id: request_id.to_string(),
                    agent_id: agent_id_from_args(args),
                    fanout_slot: agent_fanout_slot_from_args(args),
                    fanout_title: agent_fanout_title_from_args(args),
                })
                .await;
            }
            self.emit_stream_event(chat_stream::StreamEvent::ToolStarted {
                name: tool.to_string(),
                description: tool_description.clone(),
                tool_use_id: request_id.to_string(),
                parent_tool_use_id: None,
            })
            .await;
        }

        if self.should_abort_edge_work() {
            let mut result = request.rejected_result(args, self.edge_dispatch_stop_reason().into());
            settle_unexecuted_server_tool_result(self, request, &mut result).await;
            return result;
        }

        // Install a bash progress sink + 200ms ticker for the TUI's
        // live "streaming · N lines · K KB" counter. Bash is the
        // only tool that streams stdout incrementally today — other
        // tools are atomic and never emit progress. Cleanup (abort
        // ticker, clear sink) happens unconditionally at the bottom
        // of `execute_tool` via `_progress_guard`.
        let _progress_guard = (tool == "bash"
            && self.callback_tool_belongs_to_foreground(request_id))
        .then(|| {
            BashProgressGuard::install(&self.executor, tool, self.shared.stream_event_tx.as_ref())
        });

        // `tool_request` does not emit StopThinking; clear the thinking stderr line so it does
        // not fight the running-tool spinner (`\r` on the same fd).
        self.render().stop_thinking();
        // Show tool as running (in-place updatable via TerminalRegion).
        let tool_idx = if !self.shared.render_policy.suppress_tool_ui() {
            Some(self.render().tool_start_with_animation(tool, args, false))
        } else {
            None
        };

        // Skip local permission check if this tool was already approved through
        // the cloud approval gate (approval_required → user approved → tool_request).
        // This eliminates the double-prompt issue where the same operation requires
        // both cloud approval and local approval.
        let read_only_execution = request.read_only_execution;
        let cloud_approved = self
            .cloud_pre_approved
            .remove(&(request.run_id.clone(), request_id.to_owned()));

        let decision = if cloud_approved && !read_only_execution {
            crate::cli::permission_manager::GateOutcome::Allow
        } else {
            prechecked.unwrap_or_else(|| self.evaluate_request(request))
        };
        let mut denied_output = None;
        let admission_source = if cloud_approved
            || matches!(
                &decision,
                crate::cli::permission_manager::GateOutcome::NeedApproval { .. }
            ) {
            astra_tools::tool_engine::ToolInvocationAdmissionSource::ParentApproval
        } else {
            astra_tools::tool_engine::ToolInvocationAdmissionSource::Policy
        };
        let mut allowed = match decision {
            crate::cli::permission_manager::GateOutcome::Allow => true,
            crate::cli::permission_manager::GateOutcome::Deny(reason) => {
                denied_output = Some(crate::cli::permission_manager::format_denied_message(
                    &reason,
                ));
                false
            }
            crate::cli::permission_manager::GateOutcome::NeedApproval {
                tool: t,
                header,
                detail,
                reason,
            } => {
                if let Some(tx) = &self.approval_request_tx {
                    use crate::cli::chat_stream::ApprovalResponse;
                    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
                    // Issue #326 P3: compute the metadata bundle so
                    // the TUI card can render the remember preview,
                    // risk badge, and (if applicable) compound-
                    // command split. Senders without this context
                    // would call ApprovalRequest::bare instead.
                    let mut metadata = crate::tui::approval::queue::ApprovalMetadata::default();

                    // Issue #326 P4 / R2 Critical 1: compute the
                    // ApprovalRequestKey from the live request so
                    // the queue can dedup any subsequent in-flight
                    // request that resolves to byte-identical
                    // (tool, cwd, args). The user only sees one
                    // prompt; their answer broadcasts to all
                    // waiting senders.
                    let request_key =
                        astra_turn_core::approval_request_key::ApprovalRequestKey::new(
                            t.clone(),
                            std::env::current_dir().unwrap_or_default(),
                            args,
                            None,
                            uuid::Uuid::nil(),
                        );
                    metadata.request_key = Some(request_key);

                    // Issue #326 P3/P5: one shared host-side
                    // classifier feeds the risk badges, batch-group
                    // safety gate, remember-preview visibility, and the
                    // actual Always storage action.
                    let workspace_untrusted = self
                        .perm_manager
                        .as_ref()
                        .is_some_and(|pm| !pm.project_allow_rules_active());
                    let scope_ctx = approval_scope_context_for_tool(
                        &t,
                        args,
                        metadata.source_agent.is_some(),
                        workspace_untrusted,
                    );
                    metadata.risk_tags = scope_ctx.risk_tags.clone();
                    metadata.workspace_untrusted = scope_ctx.workspace_untrusted;
                    metadata.is_compound_command = scope_ctx.is_compound_command;
                    metadata.has_dynamic_eval = scope_ctx.has_dynamic_eval;
                    metadata.unsafe_rule_shape = scope_ctx.unsafe_rule_shape;
                    let always_scope = approval_default_always_scope(&scope_ctx);
                    // Show what Always will remember in product
                    // language. The persisted rule remains an internal
                    // detail; the UI must not leak permissions.json DSL.
                    if always_scope == astra_turn_core::permission::scope::AllowScope::Project {
                        // Include the package root when available so
                        // the user understands the memory boundary.
                        let cwd = std::env::current_dir().unwrap_or_default();
                        let scope_label =
                            astra_turn_core::permission::cwd_root::nearest_package_root(&cwd, None)
                                .as_deref()
                                .map(|p| {
                                    cwd.strip_prefix(p)
                                        .ok()
                                        .map(|rel| {
                                            if rel.as_os_str().is_empty() {
                                                p.file_name()
                                                    .map(|n| n.to_string_lossy().into_owned())
                                                    .unwrap_or_else(|| {
                                                        p.to_string_lossy().into_owned()
                                                    })
                                            } else {
                                                p.file_name()
                                                    .map(|n| n.to_string_lossy().into_owned())
                                                    .unwrap_or_else(|| {
                                                        p.to_string_lossy().into_owned()
                                                    })
                                            }
                                        })
                                        .unwrap_or_else(|| p.to_string_lossy().into_owned())
                                });
                        metadata.remember_preview =
                            Some(approval_memory_preview(&t, args, scope_label.as_deref()));
                    }
                    metadata.batch_group_key =
                        Some(approval_batch_group_key(&t, args, &metadata.risk_tags));

                    // Issue #326 P5 / scenario #11: when bash is
                    // about to run a local script, attach a
                    // preview of the body so the user can read
                    // the actual code before approving. We only
                    // detect simple invocations
                    // (`bash foo.sh`, `./foo.sh`); compound
                    // commands and shell idioms are handled by
                    // the compound-command tokenizer above.
                    if t == "bash" {
                        if let Some(cmd) = args.get("command").and_then(|v| v.as_str()) {
                            if let Some(script_path) =
                                astra_turn_core::permission::script_preview::looks_like_local_script(
                                    cmd,
                                )
                            {
                                let cwd = std::env::current_dir()
                                    .unwrap_or_else(|_| std::path::PathBuf::from("."));
                                if let Ok(preview) =
                                    astra_turn_core::permission::script_preview::build_script_preview(
                                        &script_path,
                                        &cwd,
                                    )
                                {
                                    if preview.has_destructive_hit
                                        && !metadata.risk_tags.contains(
                                            &astra_turn_core::permission::engine::RiskTag::BashExecute,
                                        )
                                    {
                                        // Already pushed above
                                        // for bash; this branch
                                        // exists for symmetry
                                        // when the body has a
                                        // destructive hit but
                                        // the cmd_kind didn't
                                        // mark Execute.
                                    }
                                }
                            }
                        }
                    }
                    // Issue #326 P5f / R2 Major 3: for file-mutating
                    // tools, snapshot the target file's SHA-256
                    // here (host-side, NOT from LLM args). The
                    // executor's pre-execution stale-check in
                    // ApprovalQueue::focused_stale_check compares
                    // this against a fresh read; mismatch =
                    // re-prompt with new diff. Skipping here
                    // means no stale revalidation, which is
                    // safe-fail — the user just doesn't get the
                    // protection for this tool.
                    if matches!(t.as_str(), "write_file" | "str_replace" | "edit_file") {
                        if let Some(path) = args.get("path").and_then(|v| v.as_str()) {
                            let path_buf = std::path::Path::new(path);
                            match astra_turn_core::approval_base_digest::compute_file_digest(
                                path_buf,
                            ) {
                                Ok(Some(digest)) => {
                                    metadata.base_digest = Some(digest);
                                }
                                Ok(None) => {
                                    // Brand-new write to a path
                                    // that doesn't exist yet —
                                    // base_digest stays None so
                                    // the StaleCheck routes
                                    // through StillAbsent.
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        "stream_render: failed to compute base_digest for \
                                         {tool}={path:?}: {e} — approval will lack stale revalidation",
                                        tool = t,
                                    );
                                }
                            }
                        }
                    }
                    let stale_revalidation = approval_stale_revalidation_target(&t, args)
                        .map(|path| (path, metadata.base_digest.clone()));
                    let response = match chat_stream::enqueue_interactive_request(
                        tx,
                        chat_stream::ApprovalRequest {
                            tool: t.clone(),
                            header,
                            detail,
                            reason,
                            args: args.clone(),
                            response_tx: resp_tx,
                            outcome_rx: None,
                            metadata: Some(Box::new(metadata)),
                        },
                    ) {
                        Ok(()) => {
                            self.wait_for_approval_response(
                                resp_rx,
                                self.effective_tool_cancel_token().as_ref(),
                            )
                            .await
                        }
                        Err(error) => {
                            denied_output =
                                Some(format!("Error: {t} requires approval, but {error}"));
                            Ok(ApprovalResponse::Deny)
                        }
                    };
                    let approval_interrupted = response.is_err();
                    let observer_unavailable =
                        matches!(response, Err(ApprovalWaitError::ObserverUnavailable));
                    let response = response.unwrap_or(ApprovalResponse::Deny);
                    if observer_unavailable {
                        denied_output = Some(
                            "Error: approval unavailable because the stream observer closed".into(),
                        );
                    } else if approval_interrupted {
                        denied_output =
                            Some("Error: approval interrupted before a decision".into());
                    }
                    let mut stale_revalidation_passed = true;
                    if response.is_approved() {
                        if let Some((path, previous)) = stale_revalidation.as_ref() {
                            if let Some(error) =
                                approval_stale_revalidation_error(&t, path, previous.clone())
                            {
                                stale_revalidation_passed = false;
                                denied_output = Some(error);
                            }
                        }
                    }
                    let save_warning_tx = self.shared.stream_event_tx.clone();
                    if !approval_interrupted && let Some(pm) = self.perm_manager.as_mut() {
                        apply_approval_memory_action(
                            pm,
                            approval_memory_action(
                                &response,
                                always_scope,
                                stale_revalidation_passed,
                            ),
                            &t,
                            args,
                            response.match_target(),
                            save_warning_tx.as_ref(),
                        );
                    }
                    // Issue #326 P6 / R2 Major 4: emit
                    // ApprovalResolvedEvent so audit can see
                    // what the user picked. correlation_id ties
                    // this back to the PermissionEvaluatedEvent
                    // that produced the prompt (the engine
                    // wiring populates that side; today we use
                    // a tool+timestamp scheme).
                    if !approval_interrupted {
                        let timestamp_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0);
                        let correlation_id = format!("approval-{}-{}", timestamp_ms, t);
                        let cwd = std::env::current_dir().unwrap_or_default();
                        let request_key =
                            astra_turn_core::approval_request_key::ApprovalRequestKey::new(
                                t.clone(),
                                cwd,
                                args,
                                None,
                                uuid::Uuid::nil(),
                            );
                        let core_response = match response {
                            ApprovalResponse::AllowOnce => {
                                astra_turn_core::approval_sink::ApprovalResponse::AllowOnce
                            }
                            ApprovalResponse::AlwaysAllow => {
                                astra_turn_core::approval_sink::ApprovalResponse::AlwaysAllow
                            }
                            ApprovalResponse::Deny => {
                                astra_turn_core::approval_sink::ApprovalResponse::Deny
                            }
                        };
                        let scope = response
                            .always_scope(always_scope)
                            .map(audit_scope_for_always);
                        let match_target = response.match_target().cloned().or_else(|| {
                            response.always_scope(always_scope).map(|_| {
                                astra_turn_core::permission::match_target::default_match_target(
                                    &t, args,
                                )
                            })
                        });
                        astra_turn_core::permission::audit::record_resolved_for_session(
                            self.executor.active_session_id().as_deref(),
                            astra_turn_core::permission::audit::ApprovalResolvedEvent {
                                timestamp_ms,
                                correlation_id,
                                request_key,
                                response: core_response,
                                scope,
                                match_target,
                                stale_revalidation_passed,
                            },
                        );
                    }
                    response.is_approved() && stale_revalidation_passed && !approval_interrupted
                } else {
                    // Sub-runs cannot prompt, and a non-silent host without
                    // an approval sink is misconfigured. Both fail closed with
                    // the actual bounded reason, so the agent can avoid an
                    // identical denied retry.
                    denied_output = Some(approval_unavailable_tool_output(&reason));
                    astra_core::agent_warn!(
                        "permission",
                        "Auto-denied {t}: no approval sink installed. reason={reason}"
                    );
                    if let Some(pm) = self.perm_manager.as_mut() {
                        pm.record_approval(&t, Some(args), false);
                    }
                    false
                }
            }
        };
        if allowed
            && let Err(error) = self
                .preflight_explicit_path_sandbox_expansion(tool, args)
                .await
        {
            denied_output = Some(error);
            allowed = false;
        }
        if self.should_abort_edge_work() {
            let mut result = request.rejected_result(args, self.edge_dispatch_stop_reason().into());
            settle_unexecuted_server_tool_result(self, request, &mut result).await;
            return result;
        }
        let mut measured_duration = None;
        let start = std::time::Instant::now();
        if matches!(tool, "skill" | "discover_skills") && request.admitted_skill_names.is_none() {
            allowed = false;
            denied_output =
                Some("Error: missing server-admitted skill directory authority".to_string());
        }
        let mut tool_result_fields = None;
        let mut tool_execution_marked_error = false;
        let mut output = if allowed {
            if tool == astra_runtime::turn::skill_tool::SKILL_TOOL_NAME {
                let skill_name = args
                    .get("skill_name")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let activation = args.get("resource_path").is_none();
                if let Some(resolver) = &self.skill_resolver {
                    let mut skill_context = self
                        .perm_manager
                        .as_ref()
                        .map(|manager| {
                            let inherited = manager.runtime_permission_context().inherited;
                            astra_runtime::turn::skill_tool::SkillContext {
                                read_only_execution: inherited.read_only_execution
                                    || read_only_execution,
                                ..Default::default()
                            }
                        })
                        .unwrap_or_default();
                    skill_context.read_only_execution |= read_only_execution;
                    skill_context.expose_local_skill_directory = true;
                    skill_context.admitted_skill_names = request
                        .admitted_skill_names
                        .as_ref()
                        .map(|names| names.iter().cloned().collect());
                    let executed = astra_runtime::turn::skill_tool::execute_skill_inline(
                        resolver.as_ref(),
                        tool,
                        args,
                        &skill_context,
                    )
                    .await;
                    if executed.rejected_before_execution {
                        tool_result_fields = Some(rejected_tool_result_fields());
                    }
                    if !activation {
                        tool_execution_marked_error = !executed.success;
                        executed.output
                    } else {
                        let (skill_output, execution_topology, loaded) =
                            finalize_cli_skill_execution(resolver.as_ref(), skill_name, executed);
                        tool_execution_marked_error = !loaded;
                        if let Some(value) = execution_topology {
                            tool_result_fields.get_or_insert_with(Map::new).insert(
                                "astra_skill_execution_topology".to_string(),
                                Value::String(value),
                            );
                        }
                        skill_output
                    }
                } else {
                    tool_execution_marked_error = true;
                    "Error: skill resolver not available".to_string()
                }
            } else if tool == astra_runtime::turn::skill_tool::DISCOVER_SKILLS_TOOL_NAME {
                if let Some(resolver) = &self.skill_resolver {
                    let query = args.get("query").and_then(|v| v.as_str()).unwrap_or("");
                    let catalog = resolver
                        .available_skills()
                        .into_iter()
                        .filter(|skill| {
                            request
                                .admitted_skill_names
                                .as_ref()
                                .is_some_and(|names| names.contains(&skill.name))
                        })
                        .collect::<Vec<_>>();
                    astra_runtime::turn::skill_tool::execute_discover_skills(query, &catalog)
                } else {
                    "Error: skill resolver not available".to_string()
                }
            } else if tool == astra_turn_core::interaction_types::ASK_USER_TOOL_NAME {
                let output = self.ask_user_via_tui(args).await;
                tool_execution_marked_error = output.starts_with("Error:");
                output
            } else {
                let _pending_tool_request_guard =
                    crate::cli::edge_lifecycle::PendingToolRequestGuard::acquire();
                let invocation_identity = self.tool_result_identity(request_id);
                let deadline = invocation_identity
                    .as_ref()
                    .map_or(request.execution_deadline_at, |identity| {
                        identity.execution_deadline_at
                    });
                let invocation = astra_tools::tool_engine::ToolInvocationMetadata {
                    run_id: invocation_identity
                        .as_ref()
                        .map(|identity| identity.run_id.as_str()),
                    turn_chain_id: invocation_identity
                        .as_ref()
                        .map(|identity| identity.turn_chain_id.as_str()),
                    tool_call_id: Some(request_id),
                    command_timeout_cap_ms: request.command_timeout_cap_ms,
                    observation_deadline: (tool == "task_output").then(|| {
                        deadline.into_std()
                            .checked_sub(astra_turn_core::chat_turn_heuristics::DIRECT_ACTION_SETTLEMENT_GRACE)
                            .unwrap_or_else(std::time::Instant::now)
                    }),
                    foreground_wait_epoch,
                    admission_source: Some(admission_source),
                    ..Default::default()
                };
                let (mut outcome, duration) = execute_edge_attempt(
                    Arc::clone(&self.executor),
                    tool.to_string(),
                    args.clone(),
                    invocation,
                    self.effective_tool_cancel_token(),
                    deadline,
                    self.edge_stop.clone(),
                )
                .await;
                measured_duration = Some(duration);
                // If the sandbox denied the operation, prompt the user for
                // authorization. On approval, temporarily expand the sandbox
                // boundary and retry the tool.
                if let Some(sandbox_msg) = normalize_sandbox_denied_outcome(&mut outcome) {
                    tool_result_fields = outcome.tool_result_fields.clone();
                    if self.edge_stop.admission.is_cancelled() {
                        tool_execution_marked_error = outcome.is_error;
                        outcome.output
                    } else if let Some(scope) =
                        self.sandbox_expansion_scope(tool, args, &sandbox_msg, &outcome)
                    {
                        match self
                            .resolve_sandbox_expansion_approval(tool, &sandbox_msg, &scope)
                            .await
                        {
                            Ok(())
                                if !self.edge_stop.admission.is_cancelled()
                                    && self.stream_observer_error().is_none() =>
                            {
                                let (retry, duration) = execute_edge_attempt(
                                    std::sync::Arc::clone(&self.executor), tool.to_string(), args.clone(),
                                    astra_tools::tool_engine::ToolInvocationMetadata {
                                        admission_source: Some(astra_tools::tool_engine::ToolInvocationAdmissionSource::ParentApproval),
                                        ..invocation
                                    }, self.effective_tool_cancel_token(), deadline, self.edge_stop.clone(),
                                ).await;
                                outcome = retry;
                                measured_duration = Some(duration);
                                normalize_sandbox_denied_outcome(&mut outcome);
                                tool_result_fields = outcome.tool_result_fields;
                                tool_execution_marked_error = outcome.is_error;
                                outcome.output
                            }
                            Ok(()) => {
                                tool_execution_marked_error = true;
                                format!("Error: {sandbox_msg}")
                            }
                            Err(error) => {
                                tool_execution_marked_error = true;
                                error
                            }
                        }
                    } else {
                        tool_execution_marked_error = true;
                        crate::sandbox_retry::sandbox_retry_no_expand_dir_output(tool, &sandbox_msg)
                    }
                } else {
                    tool_result_fields = outcome.tool_result_fields;
                    tool_execution_marked_error = outcome.is_error;
                    outcome.output
                }
            }
        } else {
            denied_output.unwrap_or_else(|| "Permission denied".to_string())
        };
        if !allowed {
            tool_result_fields
                .get_or_insert_with(Map::new)
                .extend(rejected_tool_result_fields());
        }
        let status = edge_tool_result_status(
            !allowed || tool_execution_marked_error,
            tool_result_fields.as_ref(),
        )
        .to_string();
        let duration_ms = measured_duration.unwrap_or_else(|| start.elapsed().as_millis() as u64);

        if tool_result_status_is_failure(&status)
            && let Some(recovery) = self
                .compensate_non_file_effects(tool, args, tool_result_fields.as_ref())
                .await
        {
            let message = if recovery["success"] == true {
                "Earlier database and session changes were restored after the failed operation."
            } else {
                "Earlier database or session changes could not be fully restored; review their state before continuing."
            };
            output.push_str("\n\n");
            output.push_str(message);
            tool_result_fields
                .get_or_insert_with(Map::new)
                .insert("non_file_recovery".into(), recovery);
        }

        let result = self
            .finish_edge_tool_with_fields(request, output, tool_result_fields, status, duration_ms)
            .await;
        // Do not let terminal presentation prevent callback failure reporting.
        if self.callback_failure.is_none()
            && let Some(idx) = tool_idx
        {
            self.render()
                .tool_done(idx, tool, args, &result.status, duration_ms, &result.output);
        }
        result
    }
}

#[async_trait::async_trait]
impl SseEdgeWork for CliSseEdgeHost<'_> {
    type Control = CliSseControl;
    fn foreground_wait_control(&self) -> Option<astra_tools::detach::ForegroundWaitControl> {
        Some(self.executor.foreground_wait_control.clone())
    }
    fn stream_observer_error(&self) -> Option<&'static str> {
        self.shared.stream_observer_error()
    }
    fn prepare_stream(&mut self, accum: &ChatTurnSseAccum) {
        self.last_bound_run_id.clone_from(&accum.run_id);
        self.batch_epoch = Some(self.executor.foreground_wait_control.epoch());
    }
    async fn apply_control(&mut self, control: CliSseControl) {
        match control {
            CliSseControl::Session(session_id) => self.bind_session(&session_id),
            CliSseControl::Approval(receipt) => self.reconcile_queued_approval(receipt).await,
            CliSseControl::Permission { run_id, selection } => {
                self.executor
                    .apply_runtime_permission_sandbox(selection.mode);
                if let Some(manager) = self.perm_manager.as_mut() {
                    manager.apply_acknowledged_mode(&run_id, &selection);
                }
                self.last_permission_selection = Some(selection);
            }
        }
    }

    fn tool_approval_was_superseded(&self, request: &ToolBatchRequest) -> bool {
        if self.approval_was_superseded(&request.run_id, &request.request_id) {
            return true;
        }
        // An accepted receipt can still be waiting behind this Edge work batch.
        let pending = self.shared.pending_approval_supersessions.borrow();
        !pending.is_empty()
            && pending.contains(&(request.run_id.clone(), request.request_id.clone()))
    }

    fn should_abort_edge_work(&self) -> bool {
        self.stream_observer_error().is_some()
            || self.edge_stop.admission.is_cancelled()
            || self.callback_delivery_closed()
            || self
                .effective_tool_cancel_token()
                .is_some_and(|token| token.is_cancelled())
    }

    fn on_server_tool_surface_admission(
        &mut self,
        request: &ToolBatchRequest,
    ) -> Result<(), String> {
        self.register_tool_result_identity(request)?;
        self.executor
            .accept_server_tool_surface_admission(&request.tool)
    }

    fn on_tool_result(&mut self, result: &ScopedEdgeToolExecResult) {
        // A local rejection retains the request's owner even when callback
        // admission has already closed and no identity map entry exists.
        if self.scoped_result_belongs_to_foreground(result) {
            self.sync_incremental_tool_result(&result.result);
        }
    }

    async fn execute_tool(&mut self, request: &ToolBatchRequest) -> EdgeToolExecResult {
        self.execute_single_tool(request, None).await
    }

    async fn resolve_approval(
        &mut self,
        request_id: &str,
        tool: &str,
        approval_kind: astra_thin_client::ApprovalKind,
        session_id: Option<&str>,
        run_id: Option<&str>,
        detail: Option<&str>,
        display_label: Option<&str>,
    ) -> EdgeApprovalResult {
        let Some(session_id) = session_id.filter(|value| !value.trim().is_empty()) else {
            return EdgeApprovalResult {
                request_id: request_id.to_string(),
                decision: "deny".to_string(),
                reason: Some("approval requires session_id".to_string()),
            };
        };
        let Some(run_id) = run_id.filter(|value| !value.trim().is_empty()) else {
            return EdgeApprovalResult {
                request_id: request_id.to_string(),
                decision: "deny".to_string(),
                reason: Some("approval requires run_id".to_string()),
            };
        };
        if self
            .queued_approvals
            .contains_key(&(run_id.to_owned(), request_id.to_owned()))
        {
            return EdgeApprovalResult {
                request_id: request_id.to_owned(),
                decision: "queued".into(),
                reason: None,
            };
        }
        if self.approval_was_superseded(run_id, request_id) {
            return EdgeApprovalResult {
                request_id: request_id.to_owned(),
                decision: "deny".into(),
                reason: Some(SUPERSEDED_APPROVAL_NOTICE.into()),
            };
        }
        // Approval uses the TUI bottom pane, outside the streamed stdout text.
        // Stop animations before handing off without changing `lines_written`,
        // which only counts stdout rows for clearing streamed text.
        self.render().stop_tool_stderr_running();
        self.render().stop_tool_stdout_anim();
        self.render().stop_thinking();
        let mut receipts = self.shared.pending_approval_supersessions.subscribe();
        let key = (run_id.to_owned(), request_id.to_owned());
        let decision = tokio::select! {
            biased;
            _ = receipts.wait_for(|pending| pending.contains(&key)) => {
                self.record_superseded_approval(run_id, request_id);
                return EdgeApprovalResult {
                    request_id: key.1,
                    decision: "deny".into(),
                    reason: Some(SUPERSEDED_APPROVAL_NOTICE.into()),
                };
            }
            choice = async {
                if self.perm_manager.is_some() {
                    self.resolve_cloud_approval_via_tui(tool, detail, display_label, approval_kind).await
                } else {
                    Ok(astra_thin_client::ApprovalDecision::Deny.into())
                }
            } => choice,
        };
        let (mut approval, observer_reason) = match decision {
            Ok(decision) => (decision, None),
            Err(ApprovalWaitError::PermissionModePending) => {
                return EdgeApprovalResult {
                    request_id: request_id.to_owned(),
                    decision: "deny".into(),
                    reason: Some("Permission mode change superseded the unstarted approval".into()),
                };
            }
            Err(ApprovalWaitError::AdmissionClosed) => {
                return EdgeApprovalResult {
                    request_id: request_id.to_owned(),
                    decision: "deny".into(),
                    reason: Some("Approval interrupted before a decision was submitted".into()),
                };
            }
            Err(ApprovalWaitError::InterfaceUnavailable(error)) => (
                astra_thin_client::ApprovalDecision::Deny.into(),
                Some(format!("Approval unavailable: {error}")),
            ),
            Err(ApprovalWaitError::ObserverUnavailable) => (
                astra_thin_client::ApprovalDecision::Deny.into(),
                Some("Approval unavailable: stream observer closed".to_string()),
            ),
        };
        let allowed = approval.decision != astra_thin_client::ApprovalDecision::Deny;
        let body = astra_thin_client::ApprovalRespondRequest {
            request_id: request_id.to_string(),
            decision: approval.decision.clone(),
            reason: observer_reason.clone(),
            session_id: session_id.to_string(),
            run_id: run_id.to_string(),
            tool_name: Some(tool.to_string()),
            approval_kind: Some(approval_kind),
        };
        let post_result = self.post_approval_with_auth_retry(&body).await;
        let outcome = match &post_result {
            Ok(ApprovalAcknowledgement::Final) => Some(chat_stream::ApprovalOutcome::Confirmed),
            Ok(ApprovalAcknowledgement::Queued) => None,
            Err(PostApprovalError::Superseded) => Some(chat_stream::ApprovalOutcome::Closed),
            Err(PostApprovalError::AlreadyRecorded(recorded, true)) => Some(
                if approval_decision_matches(&approval.decision, recorded.as_str()) {
                    chat_stream::ApprovalOutcome::Confirmed
                } else {
                    chat_stream::ApprovalOutcome::Closed
                },
            ),
            Err(_) => Some(chat_stream::ApprovalOutcome::Unconfirmed),
        };
        if let Some(outcome) = outcome
            && let Some(sender) = approval.outcome.take()
        {
            let _ = sender.send(outcome);
        }
        let acknowledged_allow = durable_allow_was_acknowledged(&post_result);
        if allowed && acknowledged_allow {
            // A previously recorded allow can cover this invocation only.
            self.cloud_pre_approved
                .insert((run_id.to_owned(), request_id.to_owned()));
        }
        match &post_result {
            Ok(ApprovalAcknowledgement::Final) => {
                self.apply_confirmed_approval(session_id, tool, approval.effect)
                    .await;
            }
            Ok(ApprovalAcknowledgement::Queued) => {
                self.queued_approvals.insert(
                    (run_id.to_owned(), request_id.to_owned()),
                    QueuedCloudApproval {
                        session_id: session_id.to_owned(),
                        tool: tool.to_owned(),
                        approval,
                    },
                );
            }
            Err(_) => {}
        }
        EdgeApprovalResult {
            request_id: request_id.to_string(),
            decision: if allowed && acknowledged_allow {
                "allow"
            } else if matches!(post_result, Ok(ApprovalAcknowledgement::Queued)) {
                "queued"
            } else {
                "deny"
            }
            .to_string(),
            reason: post_result
                .err()
                .map(|error| error.to_string())
                .or(observer_reason),
        }
    }

    async fn resolve_approvals_batch(
        &mut self,
        requests: &[EdgeApprovalRequest],
        session_id: Option<&str>,
        run_id: Option<&str>,
    ) -> Vec<EdgeApprovalResult> {
        let mut results = Vec::with_capacity(requests.len());
        for request in requests {
            // Settle one decision before the next prompt can reuse a grant.
            let result = if self.auth_failure || self.callback_failure.is_some() {
                EdgeApprovalResult {
                    request_id: request.request_id.clone(),
                    decision: "deny".into(),
                    reason: Some(
                        "approval callback delivery stopped after an earlier failure".into(),
                    ),
                }
            } else {
                self.resolve_approval(
                    &request.request_id,
                    &request.tool,
                    request.approval_kind,
                    session_id,
                    run_id,
                    request.detail.as_deref(),
                    request.display_label.as_deref(),
                )
                .await
            };
            results.push(result);
        }
        results
    }

    /// Run adjacent eligible reads concurrently. Serial work and approvals
    /// are barriers, so later reads observe all earlier writes.
    async fn execute_tools_batch(
        &mut self,
        requests: Vec<ToolBatchRequest>,
    ) -> Vec<EdgeToolExecResult> {
        self.sync_permission_manager_session_id();
        for req in &requests {
            if self.register_tool_result_identity(req).is_err() {
                return Vec::new();
            }
        }

        let n = requests.len();

        // Set batch progress for multi-tool turns.
        if n > 1 {
            self.render().tool_batch_progress = Some((1, n));
        }

        // Reject the whole batch before dispatch: we cannot promise atomic
        // rollback for arbitrary tool effects, including external commands.
        if requests
            .iter()
            .any(|req| req.args.get("transaction_id").is_some())
        {
            let out = self.reject_transaction_batch(&requests).await;
            self.render().tool_batch_progress = None;
            return out;
        }

        let mut results = Vec::with_capacity(n);
        while results.len() < n {
            let remaining = &requests[results.len()..];
            // A permission evaluation owns its audit entry. Consume the first
            // blocking decision here, before looking beyond that barrier.
            let mut reads = 0;
            let mut barrier = None;
            if remaining.len() > 1 && !self.should_abort_edge_work() {
                for req in remaining {
                    if !self.is_group_candidate(req) {
                        break;
                    }
                    let decision = self.evaluate_request(req);
                    if !matches!(decision, crate::cli::permission_manager::GateOutcome::Allow) {
                        barrier = Some(decision);
                        break;
                    }
                    reads += 1;
                }
            }
            if reads > 1 {
                results.extend(self.execute_read_group(&remaining[..reads]).await);
            } else if reads == 1 {
                results.push(
                    execute_server_budgeted(
                        self,
                        &remaining[0],
                        Some(crate::cli::permission_manager::GateOutcome::Allow),
                    )
                    .await,
                );
            }
            if reads == 0 || barrier.is_some() {
                self.render().tool_batch_progress = (n > 1).then_some((results.len() + 1, n));
                results.push(execute_server_budgeted(self, &remaining[reads], barrier).await);
            }
        }
        self.render().tool_batch_progress = None;
        results
    }
}

impl CliSseEdgeHost<'_> {
    fn is_group_candidate(&self, req: &ToolBatchRequest) -> bool {
        is_tool_concurrency_safe(&req.tool, Some(&req.args))
            && !self
                .cloud_pre_approved
                .contains(&(req.run_id.clone(), req.request_id.clone()))
            && crate::sandbox_retry::explicit_file_tool_path_args(&req.tool, &req.args)
                .iter()
                .all(|path| self.executor.resolve_checked(path).is_ok())
    }

    fn evaluate_request(
        &mut self,
        req: &ToolBatchRequest,
    ) -> crate::cli::permission_manager::GateOutcome {
        use crate::tool_safety_guard::ToolSafetyGuard;
        let check = if req.read_only_execution {
            ToolSafetyGuard::check_read_only_request
        } else {
            ToolSafetyGuard::check_request
        };
        check(self.perm_manager.as_deref_mut(), &req.tool, &req.args)
    }

    async fn execute_read_group(
        &mut self,
        requests: &[ToolBatchRequest],
    ) -> Vec<EdgeToolExecResult> {
        let mut results = Vec::with_capacity(requests.len());
        tracing::info!(
            target: "astra::tool_batching::batch_size",
            parallel_count = requests.len(),
            tool_names = ?requests.iter().map(|r| r.tool.as_str()).collect::<Vec<_>>(),
            session_id = self.executor.active_session_id().as_deref().unwrap_or(""),
            "Executing parallel tool group"
        );
        // ── Phase 1: Pre-execution UI setup (sequential, &mut self) ──
        // For parallel tools, clear progress indicator (they all run together).
        self.render().tool_batch_progress = None;

        // Parallel progress is static: terminal animation workers must not
        // block callback settlement if the terminal stops reading.
        let parallel_count = requests.len();
        let use_grouped_tool_ui = self.render().tool_ui_on_stderr() && parallel_count > 1;

        let mut ui_indices: Vec<Option<usize>> = Vec::with_capacity(requests.len());
        for (i, req) in requests.iter().enumerate() {
            // Forward tool-started event.
            let desc = self.render().format_tool_description(&req.tool, &req.args);
            if self.callback_tool_belongs_to_foreground(&req.request_id)
                && (self.shared.stream_event_tx.is_some()
                    || self.shared.stream_event_sink.is_some())
            {
                if req.tool == "agent"
                    && let Some(action) = agent_control_action(&req.args)
                {
                    self.emit_stream_event(chat_stream::StreamEvent::AgentControlStarted {
                        action: action.to_string(),
                        label: agent_control_label(&req.args, desc.clone()),
                        tool_use_id: req.request_id.clone(),
                        agent_id: agent_id_from_args(&req.args),
                        fanout_slot: agent_fanout_slot_from_args(&req.args),
                        fanout_title: agent_fanout_title_from_args(&req.args),
                    })
                    .await;
                }
                self.emit_stream_event(chat_stream::StreamEvent::ToolStarted {
                    name: req.tool.clone(),
                    description: desc,
                    tool_use_id: req.request_id.clone(),
                    parent_tool_use_id: None,
                })
                .await;
            }
            self.render().stop_thinking();

            // In grouped mode, show one progress line for all parallel tools.
            let tool_idx = if !self.shared.render_policy.suppress_tool_ui() {
                if use_grouped_tool_ui {
                    if i == 0 {
                        // Show grouped progress for the first tool only.
                        Some(self.render().tool_start_parallel_group(parallel_count))
                    } else {
                        // Other tools share the group line.
                        None
                    }
                } else {
                    Some(
                        self.render()
                            .tool_start_with_animation(&req.tool, &req.args, false),
                    )
                }
            } else {
                None
            };
            ui_indices.push(tool_idx);
        }

        if self.should_abort_edge_work() {
            for request in requests {
                results.push(
                    execute_server_budgeted(
                        self,
                        request,
                        Some(crate::cli::permission_manager::GateOutcome::Allow),
                    )
                    .await,
                );
            }
            return results;
        }

        // ── Phase 2: Concurrent execution (semaphore-capped + panic isolation) ──
        // Execute under the shared process-wide tool budget. Deliver each
        // finished result independently: another child or slow tool can have
        // a different deadline and must not hold its receipt hostage.
        let executor = std::sync::Arc::clone(&self.executor);
        // A failed result must not start more work, but does not cancel already
        // started executions or their independent callback settlement.
        let edge_stop = self.edge_stop.clone();
        // Explicit-path sandbox expansion may require an interactive approval.
        // It therefore runs only through the per-invocation retry path below,
        // after that invocation's immutable deadline has been armed.
        let mut executions: FuturesUnordered<_> = requests
            .iter()
            .enumerate()
            .map(|(pos, req)| {
                let tool = req.tool.clone();
                let args = req.args.clone();
                let command_timeout_cap_ms = req.command_timeout_cap_ms;
                let request_id = req.request_id.clone();
                let run_id = req.run_id.clone();
                let turn_chain_id = req.turn_chain_id.clone();
                let deadline_at = self
                    .tool_result_identities
                    .get(&req.request_id)
                    .map_or(req.execution_deadline_at, |identity| {
                        identity.execution_deadline_at
                    });
                let expired_before_start = tokio::time::Instant::now() >= deadline_at;
                let executor = std::sync::Arc::clone(&executor);
                let edge_stop = edge_stop.clone();
                let cancel_token_for_tool = self
                    .cancel_token
                    .map(tokio_util::sync::CancellationToken::child_token)
                    .unwrap_or_default();
                let deadline_cancellation = cancel_token_for_tool.clone();
                let result_deadline = cancel_token_for_tool.clone();
                let deadline_task = (!expired_before_start).then(|| {
                    tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                        tokio::time::sleep_until(deadline_at).await;
                        deadline_cancellation.cancel();
                    }))
                });
                async move {
                    let invocation = astra_tools::tool_engine::ToolInvocationMetadata {
                        run_id: Some(&run_id),
                        turn_chain_id: Some(&turn_chain_id),
                        tool_call_id: Some(&request_id),
                        command_timeout_cap_ms,
                        admission_source: Some(
                            astra_tools::tool_engine::ToolInvocationAdmissionSource::Policy,
                        ),
                        ..Default::default()
                    };
                    let result = execute_edge_attempt(
                        executor,
                        tool,
                        args,
                        invocation,
                        Some(cancel_token_for_tool),
                        deadline_at,
                        edge_stop,
                    )
                    .await;
                    (pos, result, result_deadline, deadline_at, deadline_task)
                }
            })
            .collect();

        let callback_target = self.edge_callback_target();
        let mut callback_tasks =
            ParallelCallbacks::new(callback_target.clone(), Arc::clone(&self.executor));
        let mut callback_failure = ParallelCallbackFailures::new();
        // A sandbox denial may need an approval after the other tools settle.
        // Reuse each invocation's cancellation token to avoid holding a denied
        // result past its deadline while another execution is still running.
        let mut denied = std::collections::HashMap::<
            usize,
            (
                tokio::time::Instant,
                tokio_util::sync::CancellationToken,
                Option<tokio_util::task::AbortOnDropHandle<()>>,
            ),
        >::new();
        let mut denied_deadlines = FuturesUnordered::new();
        let mut output_slots: Vec<Option<(Arc<crate::edge_tools::ToolExecutionOutcome>, u64)>> =
            (0..requests.len()).map(|_| None).collect();
        while !executions.is_empty() {
            tokio::select! {
                Some(result) = callback_tasks.join_next(), if !callback_tasks.is_empty() => {
                    self.observe_parallel_callback(result, &callback_target.token, &mut callback_failure);
                }
                Some(pos) = denied_deadlines.next(), if !denied_deadlines.is_empty() => {
                    if denied.remove(&pos).is_some() {
                        let (outcome, duration_ms) = output_slots[pos].as_mut().expect("denied result settled");
                        note_sandbox_retry_unavailable(parallel_outcome_mut(outcome), self.cancel_token.is_some_and(|token| token.is_cancelled()));
                        self.spawn_parallel_tool_result(
                            &mut callback_tasks, &requests[pos],
                            outcome, *duration_ms,
                        );
                    }
                }
                Some((pos, (outcome, duration_ms), deadline, deadline_at, deadline_task)) = executions.next() => {
                    let mut outcome = Arc::new(outcome);
                    let is_denied = crate::sandbox_retry::sandbox_denied_message_from_result(
                        &outcome.output, outcome.tool_result_fields.as_ref(),
                    ).is_some();
                    if is_denied && !deadline.is_cancelled() {
                        denied.insert(pos, (deadline_at, deadline.clone(), deadline_task));
                        denied_deadlines.push(async move { deadline.cancelled().await; pos });
                    } else {
                        drop(deadline_task);
                        if is_denied {
                            note_sandbox_retry_unavailable(parallel_outcome_mut(&mut outcome), self.cancel_token.is_some_and(|token| token.is_cancelled()));
                        }
                        self.spawn_parallel_tool_result(
                            &mut callback_tasks, &requests[pos],
                            &mut outcome, duration_ms,
                        );
                    }
                    output_slots[pos] = Some((outcome, duration_ms));
                }
            }
        }
        let mut outputs: Vec<_> = output_slots
            .into_iter()
            .map(|outcome| outcome.expect("all concurrent tool results settled"))
            .collect();

        // ── Phase 3: Post-execution (sequential, &mut self) ──
        // ── Phase 2.5: Sandbox-denied retry (Auto mode) ──
        // The sequential dispatch path (lines 2025–2181) wraps every
        // tool call in a SANDBOX_DENIED→prompt→retry flow; the parallel
        // batch above does not, because each future can't hold `&mut
        // self`. Handle retries here where we're sequential again: for
        // any tool that returned SANDBOX_DENIED, if the permission
        // manager's check returns Allow (the shape PermissionMode::Auto
        // produces for `sandbox_expand:*`), widen the sandbox and
        // re-execute the tool. This closes the bug in session
        // `3b7ac18f` where `cat ~/reference-agent/*` was blocked 4 times in
        // auto mode with no approval path.
        //
        // For NeedApproval and Deny we now route to the same approval
        // sink as the sequential path (issue #326 P0 #1 fix). Previously
        // both were silently `continue`d, which meant Prompt-mode users
        // never got asked about parallel sandbox-denied tools and Deny
        // rules fired by parallel retries were invisible. This restores
        // the contract that **no decision is silently dropped**:
        //   - Allow       → expand sandbox + retry
        //   - Deny(reason)→ surface the reason in the SANDBOX_DENIED
        //                   output so the LLM/user can see it
        //   - NeedApproval→ ask the TUI sink synchronously; on
        //                   approval, expand + retry; on rejection,
        //                   surface the reason
        //
        // Interactive / Prompt mode now reaches this branch too because
        // we no longer assume the parallel batch was pre-approved.
        // Earlier deadlines must not wait behind a later approval or refresh.
        let mut denied_order: Vec<_> = denied
            .iter()
            .map(|(&pos, (deadline, _, _))| (*deadline, pos))
            .collect();
        denied_order.sort_unstable();
        for (_, pos) in denied_order {
            let req = &requests[pos];
            let Some((execution_deadline, retry_cancel, _deadline_task)) = denied.remove(&pos)
            else {
                continue;
            };
            let Some(sandbox_msg) =
                normalize_sandbox_denied_outcome(parallel_outcome_mut(&mut outputs[pos].0))
            else {
                continue;
            };
            'resolve: {
                if edge_stop.admission.is_cancelled() {
                    break 'resolve;
                }
                self.drain_parallel_callbacks(
                    &mut callback_tasks,
                    &callback_target.token,
                    &mut callback_failure,
                );
                if !callback_failure.is_empty() {
                    parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                        "Error: {sandbox_msg} (tool was not retried because an earlier result could not be confirmed)"
                    );
                    parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                    break 'resolve;
                }
                if tokio::time::Instant::now() >= execution_deadline {
                    note_sandbox_retry_unavailable(
                        parallel_outcome_mut(&mut outputs[pos].0),
                        false,
                    );
                    break 'resolve;
                }
                let mut completed = Vec::new();
                let owner_verified = {
                    let verify = self.resolve_edge_owner_bearer();
                    tokio::pin!(verify);
                    loop {
                        tokio::select! {
                            biased;
                            verified = &mut verify => break verified,
                            _ = retry_cancel.cancelled() => break false,
                            _ = edge_stop.admission.cancelled() => break false,
                            Some(result) = callback_tasks.join_next(), if !callback_tasks.is_empty() => {
                                let failed = matches!(&result, Ok((_, (Err(_), _), _)) | Err(_));
                                completed.push(result);
                                if failed {
                                    break false;
                                }
                            }
                        }
                    }
                };
                for result in completed {
                    self.observe_parallel_callback(
                        result,
                        &callback_target.token,
                        &mut callback_failure,
                    );
                }
                self.drain_parallel_callbacks(
                    &mut callback_tasks,
                    &callback_target.token,
                    &mut callback_failure,
                );
                if !callback_failure.is_empty() {
                    parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                        "Error: {sandbox_msg} (tool was not retried because an earlier result could not be confirmed)"
                    );
                    parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                    break 'resolve;
                }
                if edge_stop.admission.is_cancelled() {
                    break 'resolve;
                }
                if !owner_verified || self.stream_observer_error().is_some() {
                    parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                        "Error: {sandbox_msg} (tool was not retried because execution was cancelled or its original account could not be confirmed)"
                    );
                    parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                    break 'resolve;
                }
                let tool = req.tool.clone();
                let args = req.args.clone();
                let sandbox_tool_key = format!("sandbox_expand:{tool}");
                let Some(expand_dir) =
                    self.sandbox_expansion_scope(&tool, &args, &sandbox_msg, &outputs[pos].0)
                else {
                    parallel_outcome_mut(&mut outputs[pos].0).output =
                        crate::sandbox_retry::sandbox_retry_no_expand_dir_output(
                            &tool,
                            &sandbox_msg,
                        );
                    parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                    break 'resolve;
                };
                let scope = expand_dir;
                let expand_dir = scope.path();
                let mut approved_response = None;
                let guard_args = serde_json::json!({
                    "reason": sandbox_msg.clone(),
                    "directory": expand_dir.to_string_lossy(),
                });
                let decision = crate::tool_safety_guard::ToolSafetyGuard::check_request(
                    self.perm_manager.as_deref_mut(),
                    &sandbox_tool_key,
                    &guard_args,
                );
                let approved = match decision {
                    crate::cli::permission_manager::GateOutcome::Allow => true,
                    crate::cli::permission_manager::GateOutcome::Deny(reason) => {
                        // Surface the deny reason so the LLM and user can
                        // see why the sandbox refused to widen, instead of
                        // silently continuing with the original
                        // sandbox-denied output.
                        parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                            "Error: {sandbox_msg} (sandbox expansion for {tool} denied: {reason})"
                        );
                        parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                        false
                    }
                    crate::cli::permission_manager::GateOutcome::NeedApproval {
                        tool: approval_tool,
                        header,
                        detail,
                        reason,
                    } => {
                        use crate::cli::chat_stream::ApprovalResponse;
                        if let Some(tx) = &self.approval_request_tx {
                            let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
                            let response = match chat_stream::enqueue_interactive_request(
                                tx,
                                chat_stream::ApprovalRequest::bare(
                                    approval_tool.clone(),
                                    header,
                                    detail,
                                    reason,
                                    guard_args.clone(),
                                    resp_tx,
                                ),
                            ) {
                                Ok(()) => {
                                    let mut completed = Vec::new();
                                    let response = {
                                        let wait = self.wait_for_approval_response(
                                            resp_rx,
                                            Some(&retry_cancel),
                                        );
                                        tokio::pin!(wait);
                                        loop {
                                            tokio::select! {
                                                response = &mut wait => break response,
                                                Some(expired_pos) = denied_deadlines.next(), if !denied_deadlines.is_empty() => {
                                                    if denied.remove(&expired_pos).is_some() {
                                                        let (outcome, duration_ms) = &mut outputs[expired_pos];
                                                        note_sandbox_retry_unavailable(parallel_outcome_mut(outcome), self.cancel_token.is_some_and(|token| token.is_cancelled()));
                                                        self.spawn_parallel_tool_result(
                                                            &mut callback_tasks, &requests[expired_pos],
                                                            outcome, *duration_ms,
                                                        );
                                                    }
                                                }
                                                Some(result) = callback_tasks.join_next(), if !callback_tasks.is_empty() => {
                                                    let failed = matches!(
                                                        &result,
                                                        Ok((_, (Err(_), _), _)) | Err(_)
                                                    );
                                                    completed.push(result);
                                                    if failed {
                                                        break Ok(ApprovalResponse::Deny);
                                                    }
                                                }
                                            }
                                        }
                                    };
                                    for result in completed {
                                        self.observe_parallel_callback(
                                            result,
                                            &callback_target.token,
                                            &mut callback_failure,
                                        );
                                    }
                                    response
                                }
                                Err(error) => Err(ApprovalWaitError::InterfaceUnavailable(error)),
                            };
                            let wait_error = response.as_ref().err().copied();
                            let response = response.unwrap_or(ApprovalResponse::Deny);
                            self.drain_parallel_callbacks(
                                &mut callback_tasks,
                                &callback_target.token,
                                &mut callback_failure,
                            );
                            let owner_verified = if response.is_approved() {
                                tokio::select! {
                                    biased;
                                    _ = retry_cancel.cancelled() => false,
                                    verified = self.resolve_edge_owner_bearer() => verified,
                                }
                            } else {
                                true
                            };
                            self.drain_parallel_callbacks(
                                &mut callback_tasks,
                                &callback_target.token,
                                &mut callback_failure,
                            );
                            // One selection owner: delivery/owner errors outrank
                            // interface errors, then the actual local decision.
                            if !callback_failure.is_empty() {
                                parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                                    "Error: {sandbox_msg} (tool was not retried because an earlier result could not be confirmed)"
                                );
                            } else if !owner_verified {
                                parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                                    "Error: {sandbox_msg} (tool was not retried because execution was cancelled or its original account could not be confirmed)"
                                );
                            } else if let Some(error) = wait_error {
                                match error {
                                    ApprovalWaitError::ObserverUnavailable => {
                                        parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                                            "Error: {sandbox_msg} (approval unavailable: stream observer closed)"
                                        );
                                    }
                                    ApprovalWaitError::InterfaceUnavailable(error) => {
                                        parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                                            "Error: {sandbox_msg} (approval unavailable: {error})"
                                        );
                                    }
                                    ApprovalWaitError::AdmissionClosed
                                    | ApprovalWaitError::PermissionModePending => {
                                        let cancelled = self
                                            .cancel_token
                                            .is_some_and(|token| token.is_cancelled());
                                        if cancelled
                                            || tokio::time::Instant::now() >= execution_deadline
                                        {
                                            note_sandbox_retry_unavailable(
                                                parallel_outcome_mut(&mut outputs[pos].0),
                                                cancelled,
                                            );
                                        } else {
                                            parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                                                "Error: {sandbox_msg} (sandbox expansion interrupted before a decision)"
                                            );
                                        }
                                    }
                                }
                            } else if response.is_approved() {
                                approved_response = Some((approval_tool, response.clone()));
                            } else {
                                parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                                    "Error: {sandbox_msg} (sandbox expansion denied: user denied)"
                                );
                            }
                            if edge_stop.admission.is_cancelled() {
                                break 'resolve;
                            }
                            response.is_approved()
                                && owner_verified
                                && callback_failure.is_empty()
                                && self.stream_observer_error().is_none()
                        } else {
                            // No approval sink (headless / sub-run): fail
                            // closed. The contract is enforced upstream by
                            // forcing PermissionMode::Auto for headless
                            // entries; reaching this branch with no sink
                            // means a misconfiguration. Surface a clear
                            // reason without exposing the sandbox-denied wire
                            // prefix.
                            parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                                "Error: {sandbox_msg} (approval required for sandbox_expand but no TUI; pass --mode auto or add allow rule)"
                            );
                            parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                            false
                        }
                    }
                };
                if !approved || edge_stop.admission.is_cancelled() {
                    break 'resolve;
                }
                if self.stream_observer_error().is_some() {
                    parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                        "Error: {sandbox_msg} (stream observer closed before sandbox retry)"
                    );
                    parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                    break 'resolve;
                }
                if retry_cancel.is_cancelled() || tokio::time::Instant::now() >= execution_deadline
                {
                    note_sandbox_retry_unavailable(
                        parallel_outcome_mut(&mut outputs[pos].0),
                        self.cancel_token.is_some_and(|token| token.is_cancelled()),
                    );
                    break 'resolve;
                }
                if self
                    .owner_auth_snapshot
                    .as_ref()
                    .is_some_and(|owner| !owner.is_current())
                {
                    parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                        "Error: {sandbox_msg} (tool was not retried because its original account changed)"
                    );
                    parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                    break 'resolve;
                }
                self.drain_parallel_callbacks(
                    &mut callback_tasks,
                    &callback_target.token,
                    &mut callback_failure,
                );
                if !callback_failure.is_empty() {
                    parallel_outcome_mut(&mut outputs[pos].0).output = format!(
                        "Error: {sandbox_msg} (tool was not retried because an earlier result could not be confirmed)"
                    );
                    parallel_outcome_mut(&mut outputs[pos].0).is_error = true;
                    break 'resolve;
                }
                if let Err(error) = self.executor.expand_approved_sandbox_scope(&scope) {
                    parallel_outcome_mut(&mut outputs[pos].0).output =
                        format!("Error: {sandbox_msg} ({error})");
                    break 'resolve;
                }
                if let Some((approval_tool, response)) = approved_response
                    && let Some(pm) = self.perm_manager.as_mut()
                {
                    let always_scope =
                        approval_default_always_scope(&approval_scope_context_for_tool(
                            &approval_tool,
                            &guard_args,
                            false,
                            !pm.project_allow_rules_active(),
                        ));
                    apply_approval_memory_action(
                        pm,
                        approval_memory_action(&response, always_scope, true),
                        &approval_tool,
                        &guard_args,
                        response.match_target(),
                        self.shared.stream_event_tx.as_ref(),
                    );
                    if matches!(
                        response.always_scope(always_scope),
                        Some(
                            astra_turn_core::permission::scope::AllowScope::Project
                                | astra_turn_core::permission::scope::AllowScope::RestOfSession
                                | astra_turn_core::permission::scope::AllowScope::User
                        )
                    ) {
                        pm.trust_canonical_sandbox_root(expand_dir.to_path_buf());
                    }
                }
                let retry = execute_edge_attempt(
                    std::sync::Arc::clone(&self.executor),
                    tool.clone(),
                    args,
                    astra_tools::tool_engine::ToolInvocationMetadata {
                        run_id: Some(&req.run_id),
                        turn_chain_id: Some(&req.turn_chain_id),
                        tool_call_id: Some(&req.request_id),
                        command_timeout_cap_ms: req.command_timeout_cap_ms,
                        admission_source: Some(
                            astra_tools::tool_engine::ToolInvocationAdmissionSource::ParentApproval,
                        ),
                        ..Default::default()
                    },
                    Some(retry_cancel.clone()),
                    execution_deadline,
                    edge_stop.clone(),
                );
                tokio::pin!(retry);
                let (retried, retry_dur) = loop {
                    tokio::select! {
                        result = &mut retry => break result,
                        Some(result) = callback_tasks.join_next(), if !callback_tasks.is_empty() => {
                            self.observe_parallel_callback(result, &callback_target.token, &mut callback_failure);
                        }
                        Some(expired_pos) = denied_deadlines.next(), if !denied_deadlines.is_empty() => {
                            if denied.remove(&expired_pos).is_some() {
                                let (outcome, duration_ms) = &mut outputs[expired_pos];
                                note_sandbox_retry_unavailable(parallel_outcome_mut(outcome), self.cancel_token.is_some_and(|token| token.is_cancelled()));
                                self.spawn_parallel_tool_result(
                                    &mut callback_tasks, &requests[expired_pos],
                                    outcome, *duration_ms,
                                );
                            }
                        }
                    }
                };
                let mut retried = retried;
                normalize_sandbox_denied_outcome(&mut retried);
                outputs[pos] = (Arc::new(retried), retry_dur);
            }
            let (outcome, duration_ms) = &mut outputs[pos];
            self.spawn_parallel_tool_result(&mut callback_tasks, req, outcome, *duration_ms);
        }

        // Settle accepted work before presentation: a full output pipe or a slow
        // consumer must not prevent queued callbacks from reaching the server.
        while let Some(result) = callback_tasks.join_next().await {
            self.observe_parallel_callback(result, &callback_target.token, &mut callback_failure);
        }

        for (pos, (outcome, duration_ms)) in outputs.iter().enumerate() {
            let req = &requests[pos];
            let duration_ms = *duration_ms;
            let status = edge_tool_outcome_status(outcome);
            let output = &outcome.output;

            for event in self.tool_completion_events(
                req,
                output,
                status,
                duration_ms,
                outcome.tool_result_fields.as_ref(),
            ) {
                self.emit_stream_event(event).await;
            }

            // On callback failure, presentation must not block reporting the
            // error (stderr may be a full pipe). Stream events still carry facts.
            if !callback_failure.is_empty() {
                continue;
            }
            // Tool-done UI.
            if use_grouped_tool_ui {
                // Grouped mode: print the completion line directly.
                if !self.shared.render_policy.suppress_tool_ui() {
                    self.render().tool_done_inline(
                        &req.tool,
                        &req.args,
                        status,
                        duration_ms,
                        &output,
                    );
                }
            } else if let Some(idx) = ui_indices[pos] {
                self.render()
                    .tool_done(idx, &req.tool, &req.args, status, duration_ms, &output);
            }
        }

        // Publish completed facts before an internal failure cancels their
        // stream. An external cancellation retains its normal send semantics.
        self.record_tool_result_callback_failures(
            &callback_failure,
            requests
                .iter()
                .zip(&outputs)
                .map(|(req, (outcome, _))| (req, edge_tool_outcome_status(outcome))),
        );

        // Callback tasks and their shared references are gone, so the one
        // existing outcome can move into the final result without another copy.
        for (pos, (outcome, duration_ms)) in outputs.into_iter().enumerate() {
            let req = &requests[pos];
            let outcome = Arc::try_unwrap(outcome)
                .expect("all callback owners settled before building final results");
            let status = edge_tool_outcome_status(&outcome);
            let tool_result_fields = Self::tool_result_fields_with_cli_runtime(
                &self.executor,
                &req.tool,
                outcome.tool_result_fields,
            );
            results.push(EdgeToolExecResult {
                work_attribution: req.work_attribution.clone(),
                execution_completion: None,
                request_id: req.request_id.clone(),
                tool: req.tool.clone(),
                args: req.args.clone(),
                output: outcome.output,
                tool_result_fields: Some(tool_result_fields),
                status: status.to_string(),
                duration_ms,
            });
        }

        results
    }
}

// ─── Turn result from one /chat/stream SSE stream ───────────────────────────────

/// One turn: core fields from [`ChatTurnSseAccum`] plus CLI-only edge bookkeeping and TTFT.
pub(crate) struct TurnResult {
    pub(crate) core: ChatTurnSseAccum,
    /// Time to first token in milliseconds (streaming latency).
    pub(crate) ttft_ms: Option<u64>,
    /// Ordered executions from this SSE stream (for rounds without legacy `tool_call` events).
    pub(crate) edge_tool_round: Vec<ScopedEdgeToolExecResult>,
    /// New access token obtained by an in-stream auth refresh, if any.
    pub(crate) refreshed_token: Option<String>,
    /// Callback or session-lease failure observed by this physical stream.
    /// Closing the stream does not establish the server run's terminal state
    /// or authorize a user cancellation.
    pub(crate) delivery_failure: Option<astra_core::ClassifiedError>,
    /// Callback category remains separate when an independent lease failure is primary.
    pub(crate) callback_failure: Option<astra_core::ClassifiedError>,
    /// Exact durable callback owner when supplied by the producer. This is
    /// authoritative over the consuming stream's run identity.
    pub(crate) callback_failure_run_id: Option<String>,
    /// Exact public-output operation that terminated this physical stream.
    /// Never inferred from process-global stdout state.
    pub(crate) output_transport_failure:
        Option<crate::cli::stream::streaming_types::OutputTransportFailure>,
    /// A terminal publication that could not enter the interactive observer
    /// queue without waiting. The outer turn owner may reconcile it after the
    /// stream host has returned; it is never silently discarded here.
    pub(crate) pending_reliable_stream_event: Option<chat_stream::StreamEvent>,
    pub(crate) pending_superseded_approval_notice: Option<chat_stream::StreamEvent>,
    /// Complete canonical Explain Analyze facts retained outside the lossy
    /// observer lane. The outer turn owner reconciles this before settlement.
    pub(crate) pending_explain_analyze_snapshot: Option<chat_stream::StreamEvent>,
}

impl Deref for TurnResult {
    type Target = ChatTurnSseAccum;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl DerefMut for TurnResult {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.core
    }
}

impl TurnResult {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self {
            core: ChatTurnSseAccum::default(),
            ttft_ms: None,
            edge_tool_round: Vec::new(),
            refreshed_token: None,
            delivery_failure: None,
            callback_failure: None,
            callback_failure_run_id: None,
            output_transport_failure: None,
            pending_reliable_stream_event: None,
            pending_superseded_approval_notice: None,
            pending_explain_analyze_snapshot: None,
        }
    }
}

/// Live rendering state tracked across SSE chunks within one turn.
pub(crate) struct StreamRenderState {
    /// True while showing the pre-TTFT “waiting for model” spinner (skip thought-duration log).
    waiting_for_first_sse: bool,
    thinking_start: Option<Instant>,
    thinking_spinner: Option<ThinkingSpinnerKind>,
    /// stderr preview for `reasoning_delta`: grows until viewport cap, then tail + hidden count (see `ASTRA_THINKING_VIEWPORT_LINES`).
    thinking_pane: Option<ThinkingPreviewPane>,
    /// Lines written to the terminal during streaming (stdout + stderr).
    /// Used by the re-render pass to clear all streamed output.
    pub(crate) lines_written: usize,
    /// Current column position for wrap tracking.
    col: usize,
    /// Terminal width for wrap calculation.
    term_width: usize,
    /// Incremental markdown renderer — `None` when `render_md` is false.
    md: Option<streaming_md::StreamingMarkdown>,
    /// Stderr lines written between tool calls (thinking duration, tool notices).
    stderr_lines: usize,
    /// Tool status region + lines (non-markdown); mutex so a worker thread can animate the running line.
    tool_ui: Arc<Mutex<ToolRegionState>>,
    /// stderr `\r` line while a tool runs (markdown streaming UX).
    tool_stderr_running: Option<ToolRunningLineSpinner>,
    /// Braille animation on the current running tool row (non-markdown).
    tool_stdout_anim: Option<ToolStdoutLineAnim>,
    /// When true, do not paint the stderr reasoning viewport (plan-only / hidden assistant text).
    /// Avoids broken in-place redraw when other stderr lines (e.g. project context) were printed first,
    /// and keeps plan decomposition output readable. Reasoning is still accumulated for the API.
    suppress_reasoning_viewport: bool,
    /// Accumulated output bytes for live token estimation.
    output_bytes: usize,
    /// Tool batch progress: (current_index, total_count). None when not in batch.
    tool_batch_progress: Option<(usize, usize)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToolOutputSummaryKind {
    Error,
    Diff,
    Structural,
    Preview,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ToolOutputSummary {
    kind: ToolOutputSummaryKind,
    text: String,
}

fn format_terminal_tool_summary(tool: &str, summary: &ToolOutputSummary, warning: bool) -> String {
    let is_edit_diff = matches!(summary.kind, ToolOutputSummaryKind::Diff)
        && matches!(tool, "write_file" | "str_replace" | "multi_edit");
    let rendered = if is_edit_diff {
        colorize_diff_summary(&summary.text)
    } else {
        match summary.kind {
            ToolOutputSummaryKind::Diff => summary.text.clone(),
            ToolOutputSummaryKind::Preview | ToolOutputSummaryKind::Structural => {
                if warning {
                    format!("{}", summary.text.as_str().yellow())
                } else {
                    format!("{}", summary.text.as_str().dim())
                }
            }
            ToolOutputSummaryKind::Error => format!("{}", summary.text.as_str().red()),
        }
    };

    rendered
        .lines()
        // `colorize_diff_summary` owns the complete changed-row geometry so
        // its muted surface reaches the terminal edge. Adding this generic
        // preview indent would start the background after four blank columns
        // and break that contract.
        .map(|line| {
            if is_edit_diff {
                line.to_string()
            } else {
                format!("    {line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

// ── Tool completion icon + output-summary sentinels (shared by `format_output_summary`) ──

/// Sentinel strings returned by search tools when nothing matched.
const SEARCH_NO_MATCH_SENTINELS: &[&str] = &["No matches", "No visible matches"];
/// Sentinel strings returned by glob tools when nothing matched.
const GLOB_NO_MATCH_SENTINELS: &[&str] = &["No files", "No visible files"];
/// Platform banner prefixes that indicate a warning/note/incomplete-output injected by astra (not tool output).
const PLATFORM_WARNING_PREFIXES: &[&str] = &["⚠ WARNING:", "⚠ Note:"];
/// `read_file` synthetic lines to exclude from "content line" counts.
const READ_FILE_METADATA_PREFIXES: &[&str] = &["[Auto-expanded", "[truncated"];

#[inline]
fn str_starts_with_any_prefix(text: &str, prefixes: &[&str]) -> bool {
    prefixes.iter().any(|&p| text.starts_with(p))
}

#[inline]
fn tool_slow_warning_threshold_ms(tool: &str) -> u64 {
    match tool {
        "bash" | "shell" | "shell_exec" => 60_000,
        _ => 30_000,
    }
}

/// True when astra injected a banner line (`read_file` repeat warning, etc.).
///
/// Line-based only (never substring-scan the whole buffer): grep hits may contain `⚠ WARNING:`
/// inside file content.
fn tool_output_has_platform_warning_banner(output: &str) -> bool {
    // Fast path: banners always contain U+26A0; skip per-line work on huge grep output.
    if !output.contains('⚠') {
        return false;
    }
    output.lines().any(|line| {
        let t = line.trim_start();
        str_starts_with_any_prefix(t, PLATFORM_WARNING_PREFIXES)
    })
}

/// Describe only what the normalized tool receipt proves. Never echo a note,
/// query or backend error into terminal history.
pub(crate) fn memory_completion(args: &Value, status: &str, output: &str) -> String {
    let Ok(mut receipt) = serde_json::from_str::<Value>(output) else {
        return "Memory result unconfirmed".into();
    };
    if !receipt["error"].is_null() || receipt["success"] == false {
        return match receipt["error"]["code"].as_str() {
            Some("memory_service_failure") => "Memory service unavailable",
            Some("memory_content_blocked") => "Sensitive memory blocked",
            Some("memory_access_disabled" | "memory_self_hosted_access_disabled") => {
                "Memory access disabled"
            }
            Some("memory_read_denied" | "memory_consent_denied" | "memory_write_scope_missing") => {
                "Memory access denied"
            }
            _ => "Memory result unconfirmed",
        }
        .into();
    }
    if !crate::cli::tool_result_status::tool_result_status_is_canonical_success(status) {
        return "Memory".into();
    }
    let action = args["action"].as_str().unwrap_or_default();
    let outcome = receipt["status"].as_str();
    match (action, outcome) {
        ("remember" | "update" | "forget", Some("pending" | "accepted" | "queued")) => {
            "Memory change pending · /memory".into()
        }
        ("remember" | "update", Some("completed"))
            if astra_memoria::confirmed_memory_id(&receipt).is_ok() =>
        {
            if action == "remember" {
                "Saved memory · /memory".into()
            } else {
                "Updated memory · /memory".into()
            }
        }
        ("forget", Some("completed"))
            if receipt["warning"].is_null()
                && receipt
                    .get("purged")
                    .or_else(|| receipt.get("deleted_count"))
                    .and_then(Value::as_u64)
                    .is_some_and(|n| n > 0) =>
        {
            "Removed memory · /memory".into()
        }
        ("forget", Some("not_found")) => "Memory not found".into(),
        ("forget", Some("partial")) => "Some memories remain · /memory".into(),
        ("recall" | "profile", None) => {
            if astra_memoria::working_recall_incomplete(&receipt) {
                return "Memory search incomplete".into();
            }
            let Some(rows) = astra_memoria::strict_recall_entries_mut(&mut receipt) else {
                return "Memory result unconfirmed".into();
            };
            match rows.len() {
                0 => "No matching memories".into(),
                1 => "Found 1 memory".into(),
                n => format!("Found {n} memories"),
            }
        }
        ("expand", _)
            if receipt["memory_id"].is_string() && receipt["memory_id"] == args["memory_id"] =>
        {
            "Read memory".into()
        }
        ("remember" | "update" | "forget", _) => "Memory change unconfirmed · /memory".into(),
        _ => "Memory".into(),
    }
}

/// Tool completion icon: optional empty→warn (see below), platform banners, slow runs; else ok.
///
/// **Empty stdout:** warn only for `read_file` / `bash` / `shell` — those should
/// normally return bytes. `grep` / `glob` often mean “nothing matched” or an edge empty payload
/// while `status == ok`; that is **not** a warning.
///
/// Does **not** scan bash stdout for `warning:` (too many false positives from diffs / rustc).
fn tool_completion_icon(
    tool: &str,
    status: &str,
    output: &str,
    duration_ms: u64,
) -> (String, bool) {
    if tool_result_status_is_failure(status) {
        return (tool_result_status_icon(status), false);
    }

    // Skipped is protective deduplication, not an error — show warning icon
    if tool_result_status_is_skipped(status) {
        return (theme::icon_warn(), true);
    }

    let trimmed = output.trim();

    let warn_if_empty_ok_status = matches!(tool, "read_file" | "bash" | "shell" | "shell_exec");
    if warn_if_empty_ok_status && trimmed.is_empty() {
        return (theme::icon_warn(), true);
    }

    if tool_output_has_platform_warning_banner(trimmed) {
        return (theme::icon_warn(), true);
    }

    if duration_ms > tool_slow_warning_threshold_ms(tool) {
        return (theme::icon_warn(), true);
    }

    (theme::icon_ok(), false)
}

impl StreamRenderState {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::with_term_width(80, false, false)
    }

    fn with_term_width(tw: usize, render_md: bool, suppress_reasoning_viewport: bool) -> Self {
        let w = tw.max(1);
        Self {
            waiting_for_first_sse: false,
            thinking_start: None,
            thinking_spinner: None,
            thinking_pane: None,
            lines_written: 0,
            col: 0,
            term_width: w,
            md: if render_md {
                Some(streaming_md::StreamingMarkdown::new(w))
            } else {
                None
            },
            stderr_lines: 0,
            tool_ui: Arc::new(Mutex::new(ToolRegionState {
                region: terminal_region::TerminalRegion::new(),
                lines: Vec::new(),
            })),
            tool_stderr_running: None,
            tool_stdout_anim: None,
            suppress_reasoning_viewport,
            output_bytes: 0,
            tool_batch_progress: None,
        }
    }

    fn tool_ui_on_stderr(&self) -> bool {
        self.md.is_some() || !io::stdout().is_terminal()
    }

    fn write_tool_stderr_line(line: String) -> bool {
        if io::stderr().is_terminal() {
            matches!(
                crate::cli::stream::output_sink::write_stderr_line(&line),
                Ok(crate::cli::stream::output_sink::OutputWriteStatus::Written)
            )
        } else {
            crate::cli::stream::output_sink::queue_stderr_diagnostic(line)
        }
    }

    fn stop_tool_stderr_running(&mut self) {
        if let Some(s) = self.tool_stderr_running.take() {
            s.stop_clear();
        }
    }

    fn stop_tool_stdout_anim(&mut self) {
        if let Some(mut a) = self.tool_stdout_anim.take() {
            a.stop_join();
        }
    }

    /// Account for text written to the terminal (stdout or stderr).
    pub(crate) fn track_output(&mut self, text: &str) {
        for ch in text.chars() {
            if ch == '\n' {
                self.lines_written += 1;
                self.col = 0;
            } else {
                self.col += 1;
                if self.col >= self.term_width {
                    self.lines_written += 1;
                    self.col = 0;
                }
            }
        }
    }

    /// Account for a full line written via eprintln! (adds 1 line).
    pub(crate) fn track_eprintln(&mut self) {
        self.stderr_lines += 1;
        if self.md.is_none() {
            self.lines_written += 1;
        }
        self.col = 0;
    }

    /// Spinner during HTTP/TTFB before any SSE event is decoded (reuses stderr spinner slot).
    fn start_waiting_for_model(&mut self) {
        if self.thinking_spinner.is_some() || self.thinking_pane.is_some() {
            return;
        }
        if !io::stderr().is_terminal() {
            return;
        }
        self.waiting_for_first_sse = true;
        self.thinking_start.get_or_insert_with(Instant::now);
        self.thinking_spinner = Some(ThinkingSpinnerKind::TtftWait(TtftWaitLineSpinner::start()));
    }

    fn start_thinking(&mut self) {
        if self.thinking_pane.is_some() {
            return;
        }
        self.waiting_for_first_sse = false;
        if let Some(spinner) = self.thinking_spinner.take() {
            spinner.stop_clear();
        }
        self.thinking_start.get_or_insert_with(Instant::now);
        let rows = thinking_viewport_rows();
        // ThinkingPreviewPane now uses stdout (via TerminalRegion), so it works
        // in both markdown and non-markdown modes without cursor conflicts.
        let use_pane = rows > 0 && io::stdout().is_terminal() && !self.suppress_reasoning_viewport;
        if !use_pane && !self.suppress_reasoning_viewport && io::stderr().is_terminal() {
            self.thinking_spinner = Some(ThinkingSpinnerKind::Classic(Spinner::start(
                "Thinking".to_string(),
            )));
        }
    }

    fn push_thinking_preview_chunk(&mut self, chunk: &str) {
        if chunk.is_empty() || self.suppress_reasoning_viewport {
            return;
        }
        // Track output bytes for token estimation
        self.output_bytes = self.output_bytes.saturating_add(chunk.len());
        self.thinking_start.get_or_insert_with(Instant::now);
        let rows = thinking_viewport_rows();
        // ThinkingPreviewPane and StreamingMarkdown both use stdout (TerminalRegion).
        // Before updating thinking pane, pause markdown's unstable region to avoid
        // cursor desync between independent regions.
        if rows > 0 && io::stdout().is_terminal() {
            if let Some(md) = &mut self.md {
                md.pause_unstable();
            }
            if self.thinking_pane.is_none() {
                self.thinking_pane = Some(ThinkingPreviewPane::new(rows, self.term_width));
            }
            if let Some(pane) = &mut self.thinking_pane {
                // Feed output bytes to pane for live token display
                pane.set_output_bytes(self.output_bytes);
                pane.push_chunk(chunk);
            }
        }
    }

    /// Refresh the thinking pane header (elapsed time + token count) without new content.
    fn tick_thinking_pane(&mut self) {
        if let Some(pane) = &mut self.thinking_pane {
            if let Some(md) = &mut self.md {
                md.pause_unstable();
            }
            // Update output bytes so token counter refreshes
            pane.set_output_bytes(self.output_bytes);
            pane.tick();
        }
    }

    fn stop_thinking(&mut self) {
        let summary = self.thinking_pane.as_ref().map(|pane| pane.summary_line());
        if let Some(mut pane) = self.thinking_pane.take() {
            pane.clear();
        }
        if let Some(spinner) = self.thinking_spinner.take() {
            spinner.stop_clear();
        }
        let skip_thought_duration_log = self.waiting_for_first_sse;
        self.waiting_for_first_sse = false;
        if let Some(_start) = self.thinking_start.take()
            && !skip_thought_duration_log
            && let Some(line) = summary
        {
            if self.md.is_none() {
                stdout_println!("{line}");
                let _ = crate::cli::stream::output_sink::flush_stdout();
                self.lines_written += 1;
                self.col = 0;
            } else {
                eprintln!("{line}");
                self.stderr_lines += 1;
            }
        }
    }

    fn clear_thinking_with_summary(&mut self, mut pane: ThinkingPreviewPane, summary: &str) {
        pane.clear();
        if self.md.is_none() {
            stdout_println!("{summary}");
            let _ = crate::cli::stream::output_sink::flush_stdout();
            self.lines_written += 1;
            self.col = 0;
        } else {
            eprintln!("{summary}");
            self.stderr_lines += 1;
        }
    }

    /// Show a tool as "running" with Cursor-style description (single line).
    fn tool_start(&mut self, tool: &str, args: &Value) -> usize {
        self.tool_start_with_animation(tool, args, true)
    }

    fn tool_start_with_animation(&mut self, tool: &str, args: &Value, animate: bool) -> usize {
        let description = self.format_tool_description(tool, args);
        let styled_desc = style_tool_description(tool, &description);
        if let Some(pane) = self.thinking_pane.take() {
            let summary = pane.summary_line();
            self.clear_thinking_with_summary(pane, &summary);
        }
        self.suppress_reasoning_viewport = true;
        if self.tool_ui_on_stderr() {
            if !animate {
                let prefix = match self.tool_batch_progress {
                    Some((cur, total)) if total > 1 => format!("[{}/{}] ", cur, total),
                    _ => String::new(),
                };
                let line = format!("  {} {}{} …", theme::icon_running(), prefix, styled_desc);
                self.show_static_tool_progress(&line);
                return 0;
            }
            self.stop_tool_stderr_running();
            if io::stderr().is_terminal() {
                // Spinner uses plain description (truncated internally with .dim())
                // Pass batch progress for [1/5] prefix when running multiple tools.
                self.tool_stderr_running = Some(ToolRunningLineSpinner::start_with_progress(
                    description,
                    self.tool_batch_progress,
                ));
            } else {
                // Non-terminal: include progress prefix inline.
                let prefix = match self.tool_batch_progress {
                    Some((cur, total)) if total > 1 => format!("[{}/{}] ", cur, total),
                    _ => String::new(),
                };
                let line = format!("  {} {}{} …", theme::icon_running(), prefix, styled_desc);
                if Self::write_tool_stderr_line(line) {
                    self.stderr_lines += 1;
                }
            }
            return 0;
        }
        self.stop_tool_stdout_anim();
        let idx = {
            let mut g = astra_core::sync_poison::recover_mutex_lock(&self.tool_ui);
            let idx = g.lines.len();
            // Include progress prefix for stdout mode too.
            let prefix = match self.tool_batch_progress {
                Some((cur, total)) if total > 1 => format!("[{}/{}] ", cur, total),
                _ => String::new(),
            };
            let line = format!("  {} {}{} …", theme::icon_running(), prefix, styled_desc);
            g.lines.push(line);
            let lines = g.lines.clone();
            g.region.update(lines);
            idx
        };
        if animate {
            self.tool_stdout_anim = Some(ToolStdoutLineAnim::start(
                self.tool_ui.clone(),
                idx,
                description, // Plain text for spinner animation
            ));
        }
        idx
    }

    /// Show a static progress line without creating a blocking spinner worker.
    fn show_static_tool_progress(&mut self, line: &str) {
        let displayed = if !io::stderr().is_terminal() {
            Self::write_tool_stderr_line(line.to_owned())
        } else if cfg!(target_os = "linux") {
            crate::cli::stream::output_sink::try_write_stderr_line(line)
        } else {
            false
        };
        if displayed {
            self.stderr_lines += 1;
        }
    }

    fn tool_start_parallel_group(&mut self, count: usize) -> usize {
        let description = format!("Running {} tools in parallel", count);
        let line = format!("  {} {} …", theme::icon_running(), description.dim());
        self.show_static_tool_progress(&line);
        0 // Index not used for grouped progress
    }

    /// Format a Cursor-style tool description: "Grepped pattern in path", "Read file lines X-Y"
    fn format_tool_description(&self, tool: &str, args: &Value) -> String {
        self.format_tool_description_with_output(tool, args, None)
    }

    /// Format tool description, optionally adjusting based on output.
    /// For read_file, detects auto-expand and adjusts description accordingly.
    ///
    /// Canonical per-tool formatting lives in
    /// [`astra_turn_core::tool_preview::render_preview`] — a shared
    /// function used by both this scrollback renderer and the
    /// permission approval prompt so the two views stay in lockstep.
    /// This method only handles the adjustments that depend on
    /// *runtime* state the pure previewer doesn't know about:
    /// terminal width (for budget) and the tool's output buffer (for
    /// `read_file` auto-expand detection).
    fn format_tool_description_with_output(
        &self,
        tool: &str,
        args: &Value,
        completion: Option<(&str, &str)>,
    ) -> String {
        if tool == "memory"
            && let Some((status, output)) = completion
        {
            return memory_completion(args, status, output);
        }
        // Dynamic budget based on terminal width.
        // Layout: "  ✓ {description} {duration}" — prefix ~6 chars, duration ~6 chars.
        let term_w = self.term_width;
        let desc_budget = term_w.saturating_sub(14);

        // read_file auto-expand: when the model requested a ranged
        // read but the tool returned the full file because it was
        // within the auto-expand threshold, the description should
        // read "(full)" instead of showing the requested range. This
        // cross-cuts args + output so it lives here, not in the pure
        // previewer.
        if tool == "read_file" {
            let auto_expanded = completion
                .map(|(_, o)| o.starts_with("[Auto-expanded to full file"))
                .unwrap_or(false);
            if auto_expanded {
                let path = args.get("path").and_then(Value::as_str).unwrap_or("");
                let path_budget = desc_budget.saturating_sub(10).max(20);
                let short_path = astra_text_utils::str_preview::shorten_path(path, path_budget);
                return format!("Reading: {short_path} (full)");
            }
        }

        astra_turn_core::tool_preview::render_preview(
            tool,
            args,
            astra_turn_core::tool_preview::PreviewStyle::Concise,
            desc_budget,
        )
    }

    /// Update a tool line to show completion status with Cursor-style summary.
    fn tool_done(
        &mut self,
        idx: usize,
        tool: &str,
        args: &Value,
        status: &str,
        duration_ms: u64,
        output: &str,
    ) {
        let output_summary = self.format_output_summary(tool, output, status);
        let duration_suffix = format_duration_suffix(duration_ms);
        // Get smart icon based on status and output analysis.
        let (icon, is_warning) = tool_completion_icon(tool, status, output, duration_ms);
        let extra_line = if tool_result_status_is_failure(status) {
            let err_msg = output_summary
                .as_ref()
                .map(|summary| summary.text.clone())
                .unwrap_or_else(|| "failed".to_string());
            format!("    {}", err_msg.red())
        } else if tool_result_status_is_skipped(status) {
            // Skipped = protective deduplication. Show as dim warning, not red error.
            let msg = output_summary
                .as_ref()
                .map(|summary| summary.text.clone())
                .unwrap_or_else(|| "skipped (duplicate)".to_string());
            format!("    {}", msg.dim())
        } else if is_warning {
            output_summary
                .as_ref()
                .map(|summary| format_terminal_tool_summary(tool, summary, true))
                .unwrap_or_default()
        } else {
            output_summary
                .as_ref()
                .map(|summary| format_terminal_tool_summary(tool, summary, false))
                .unwrap_or_default()
        };
        if self.tool_ui_on_stderr() {
            self.stop_tool_stderr_running();
            let description =
                self.format_tool_description_with_output(tool, args, Some((status, output)));
            let styled_desc = style_tool_description(tool, &description);
            let dur_display = format!("{}", duration_suffix.dim());
            let mut out_lines = usize::from(Self::write_tool_stderr_line(format!(
                "  {} {}{}",
                icon, styled_desc, dur_display
            )));
            if !extra_line.is_empty() {
                let extra_rows = extra_line.matches('\n').count() + 1;
                if Self::write_tool_stderr_line(extra_line) {
                    out_lines = out_lines.saturating_add(extra_rows);
                }
            }
            self.stderr_lines = self.stderr_lines.saturating_add(out_lines);
            // In md mode, tool-done lines go to stderr but still occupy terminal rows.
            // Track them in `lines_written` so subsequent MoveUp-based clearing
            // accounts for these rows instead of leaving residual text on screen.
            self.lines_written = self.lines_written.saturating_add(out_lines);
            self.col = 0;
            return;
        }
        self.stop_tool_stdout_anim();
        let description =
            self.format_tool_description_with_output(tool, args, Some((status, output)));
        let styled_desc = style_tool_description(tool, &description);
        let dur_display = format!("{}", duration_suffix.dim());
        let mut g = astra_core::sync_poison::recover_mutex_lock(&self.tool_ui);
        if idx < g.lines.len() {
            g.lines[idx] = format!("  {icon} {styled_desc}{dur_display}");
            if !extra_line.is_empty() {
                let insert_pos = idx + 1;
                if insert_pos <= g.lines.len() {
                    g.lines.insert(insert_pos, extra_line.clone());
                }
                // TerminalRegion may render extra_line in-place, but if the region
                // overflows its allocated height the extra line spills to stdout.
                // Track it defensively so MoveUp accounts for the potential new row.
                let extra_rows = extra_line.matches('\n').count().saturating_add(1);
                self.lines_written = self.lines_written.saturating_add(extra_rows);
            }
            let lines = g.lines.clone();
            g.region.update(lines);
        }
    }

    /// Print tool completion directly (for grouped parallel tools).
    /// Unlike `tool_done`, doesn't try to update a specific line index.
    fn tool_done_inline(
        &mut self,
        tool: &str,
        args: &Value,
        status: &str,
        duration_ms: u64,
        output: &str,
    ) {
        let output_summary = self.format_output_summary(tool, output, status);
        let duration_suffix = format_duration_suffix(duration_ms);
        let description =
            self.format_tool_description_with_output(tool, args, Some((status, output)));
        let styled_desc = style_tool_description(tool, &description);
        let dur_display = format!("{}", duration_suffix.dim());

        // Get smart icon based on status and output analysis.
        let (icon, is_warning) = tool_completion_icon(tool, status, output, duration_ms);
        let extra_line = if tool_result_status_is_failure(status) {
            let err_msg = output_summary
                .as_ref()
                .map(|summary| summary.text.clone())
                .unwrap_or_else(|| "failed".to_string());
            format!("    {}", err_msg.red())
        } else if tool_result_status_is_skipped(status) {
            // Skipped = protective deduplication. Show as dim warning, not red error.
            let msg = output_summary
                .as_ref()
                .map(|summary| summary.text.clone())
                .unwrap_or_else(|| "skipped (duplicate)".to_string());
            format!("    {}", msg.dim())
        } else if is_warning {
            output_summary
                .as_ref()
                .map(|summary| format_terminal_tool_summary(tool, summary, true))
                .unwrap_or_default()
        } else {
            output_summary
                .as_ref()
                .map(|summary| format_terminal_tool_summary(tool, summary, false))
                .unwrap_or_default()
        };

        let mut out_lines = usize::from(Self::write_tool_stderr_line(format!(
            "  {} {}{}",
            icon, styled_desc, dur_display
        )));
        if !extra_line.is_empty() {
            let extra_rows = extra_line.matches('\n').count() + 1;
            if Self::write_tool_stderr_line(extra_line) {
                out_lines = out_lines.saturating_add(extra_rows);
            }
        }
        self.stderr_lines = self.stderr_lines.saturating_add(out_lines);
        // Tool-done lines occupy terminal rows even though they go to stderr.
        // Track them in `lines_written` so that subsequent MoveUp-based clearing
        // moves the cursor past these lines instead of leaving residual text.
        // NOTE: This applies in both normal and md mode (matches tool_done behavior).
        self.lines_written = self.lines_written.saturating_add(out_lines);
        self.col = 0;
    }

    /// Format tool output for completion UI.
    /// Preview-like outputs are collapsed to one-line metadata by default,
    /// while structural summaries and errors keep their extra detail.
    fn format_output_summary(
        &self,
        tool: &str,
        output: &str,
        status: &str,
    ) -> Option<ToolOutputSummary> {
        if tool == "memory" {
            return None;
        }
        let structural = |text: String| ToolOutputSummary {
            kind: ToolOutputSummaryKind::Structural,
            text,
        };
        let diff_summary = |text: String| ToolOutputSummary {
            kind: ToolOutputSummaryKind::Diff,
            text,
        };
        let preview = |text: String| ToolOutputSummary {
            kind: ToolOutputSummaryKind::Preview,
            text,
        };
        if tool_result_status_is_failure(status) {
            return Some(ToolOutputSummary {
                kind: ToolOutputSummaryKind::Error,
                text: format_tool_error_summary(tool, output),
            });
        }
        let line_count = output.lines().count();
        let byte_size = output.len();
        match tool {
            "mo_query" => summarize_mo_query_output(output).map(structural),
            "web_fetch" => summarize_web_fetch_output(output).map(structural),
            "bash" | "shell" | "shell_exec" => {
                if output.trim().is_empty() {
                    return None;
                }
                let meaningful_count = output
                    .lines()
                    .map(|l| l.trim())
                    .filter(|l| !l.is_empty())
                    .count();
                if meaningful_count == 0 {
                    return None;
                }
                Some(preview(format!(
                    "{} captured",
                    pluralize_with_count(meaningful_count, "line", "lines")
                )))
            }
            "read_file" => {
                // Only skip our metadata lines, not code that happens to start with '['
                let is_metadata = |l: &&str| {
                    str_starts_with_any_prefix(l, READ_FILE_METADATA_PREFIXES)
                        || str_starts_with_any_prefix(l.trim_start(), PLATFORM_WARNING_PREFIXES)
                };

                // Count all non-empty, non-metadata lines for accurate remaining count
                let total_content_lines = output
                    .lines()
                    .filter(|l| !is_metadata(l) && !l.is_empty())
                    .count();

                let content_lines: Vec<&str> = output
                    .lines()
                    .filter(|l| !is_metadata(l) && !l.is_empty())
                    .take(10)
                    .collect();

                if content_lines.is_empty() {
                    return Some(structural(format!(
                        "{line_count} lines, {}",
                        format_byte_size(byte_size)
                    )));
                }
                Some(preview(format!(
                    "{} read ({})",
                    pluralize_with_count(total_content_lines, "file line", "file lines"),
                    format_byte_size(byte_size)
                )))
            }

            "grep" | "search" => {
                let head = output.trim_start();
                if str_starts_with_any_prefix(head, SEARCH_NO_MATCH_SENTINELS) {
                    return Some(structural("no matches".to_string()));
                }
                let match_lines: Vec<&str> = output.lines().collect();
                let total = match_lines.len();
                // Extract unique file names from grep output (file:line:content format)
                let mut files: Vec<&str> = Vec::new();
                for line in match_lines.iter().take(50) {
                    if let Some(colon_pos) = line.find(':') {
                        let file = &line[..colon_pos];
                        if !files.contains(&file) {
                            files.push(file);
                        }
                    }
                }
                if files.is_empty() {
                    Some(preview(pluralize_with_count(total, "match", "matches")))
                } else {
                    let file_count = files.len();
                    Some(preview(format!("{total} matches in {file_count} file(s)")))
                }
            }
            "write_file" | "str_replace" | "multi_edit" | "delete_file" => {
                if tool == "delete_file" {
                    return Some(structural("deleted".to_string()));
                }
                // str_replace: sentinel-wrapped diff; write_file: JSON `_cli_unified_diff` (same as headless preview).
                let diff_block = extract_cli_diff_block(output);
                if let Some(ref diff) = diff_block {
                    let preview = compact_unified_diff_preview(diff.as_ref(), 5);
                    if !preview.is_empty() {
                        return Some(diff_summary(preview));
                    }
                }
                // Fallback: check if output itself looks like a diff
                if output
                    .lines()
                    .any(|l| l.starts_with("+++ ") || l.starts_with("--- "))
                {
                    let preview = compact_unified_diff_preview(output, 5);
                    if !preview.is_empty() {
                        return Some(diff_summary(preview));
                    }
                }
                if tool == "write_file"
                    && let Ok(v) = serde_json::from_str::<Value>(output.trim())
                    && v.get("success").and_then(|s| s.as_bool()) == Some(true)
                {
                    let bytes =
                        v.get("bytes_written").and_then(|b| b.as_u64()).unwrap_or(0) as usize;
                    return Some(structural(format!("{} written", format_byte_size(bytes))));
                }
                if output.trim().is_empty() {
                    Some(structural("done".to_string()))
                } else {
                    Some(structural(truncate_line(output.trim(), 60)))
                }
            }
            "list_dir" => {
                let entries = output.lines().filter(|l| !l.trim().is_empty()).count();
                Some(structural(format!("{entries} entries")))
            }
            "glob" => {
                let lines: Vec<&str> = output.lines().filter(|l| !l.trim().is_empty()).collect();
                // `glob` returns a single sentinel line when nothing matched (not a path).
                if lines.len() == 1 {
                    let only = lines[0].trim();
                    if str_starts_with_any_prefix(only, GLOB_NO_MATCH_SENTINELS) {
                        return Some(structural("no matches".to_string()));
                    }
                }
                let files = lines;
                let total = files.len();
                if total == 0 {
                    Some(structural("no matches".to_string()))
                } else {
                    // Show file paths with dim styling for directory parts
                    let shown: Vec<String> = files
                        .iter()
                        .take(5)
                        .map(|f| {
                            let path = f.trim().trim_end_matches('/'); // Remove trailing slash
                            if let Some(last_slash) = path.rfind('/') {
                                let filename = &path[last_slash + 1..];
                                if filename.is_empty() {
                                    // Path like "/" or unusual case
                                    path.to_string()
                                } else {
                                    format!("{}{}", path[..=last_slash].dim(), filename)
                                }
                            } else {
                                path.to_string()
                            }
                        })
                        .collect();
                    let mut summary = format!("{total} file(s)");
                    for f in &shown {
                        summary.push_str(&format!("\n    {f}"));
                    }
                    let remaining = total.saturating_sub(5);
                    if remaining > 0 {
                        summary
                            .push_str(&format!("\n    {}", format!("… +{remaining} more").dim()));
                    }
                    Some(structural(summary))
                }
            }
            "skill" => {
                if output.trim().is_empty() {
                    return None;
                }
                let meaningful_count = output
                    .lines()
                    .map(|l| l.trim())
                    .filter(|l| !l.is_empty())
                    .count();
                if meaningful_count == 0 {
                    return None;
                }
                Some(preview(format!(
                    "{} captured",
                    pluralize_with_count(meaningful_count, "output line", "output lines")
                )))
            }
            other if other.starts_with("mcp_") => {
                if output.trim().is_empty() {
                    return None;
                }
                if let Some(summary) = summarize_json_output(output) {
                    return Some(structural(summary));
                }
                let meaningful_count = output
                    .lines()
                    .map(|l| l.trim())
                    .filter(|l| !l.is_empty())
                    .count();
                if meaningful_count == 0 {
                    return None;
                }
                Some(preview(format!(
                    "{} captured",
                    pluralize_with_count(meaningful_count, "output line", "output lines")
                )))
            }
            _ => {
                if let Some(summary) = summarize_json_output(output) {
                    Some(structural(summary))
                } else if line_count > 1 {
                    Some(structural(format!("{line_count} lines")))
                } else if output.trim().is_empty() {
                    None
                } else {
                    Some(structural(truncate_line(output.trim(), 60)))
                }
            }
        }
    }
}

fn pluralize_with_count(count: usize, singular: &str, plural: &str) -> String {
    if count == 1 {
        format!("1 {singular}")
    } else {
        format!("{count} {plural}")
    }
}

fn mysql_table_cells(line: &str) -> Vec<String> {
    line.trim()
        .trim_matches('|')
        .split('|')
        .map(|cell| cell.trim().to_string())
        .filter(|cell| !cell.is_empty())
        .collect()
}

fn summarize_mo_query_output(output: &str) -> Option<String> {
    let trimmed = output.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Some(line) = trimmed
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("Query OK") || line.contains("rows affected"))
    {
        return Some(truncate_line(line, 80));
    }

    let table_rows: Vec<&str> = trimmed
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with('|'))
        .collect();
    if table_rows.is_empty() {
        return None;
    }

    let columns = mysql_table_cells(table_rows[0]);
    if columns.is_empty() {
        return None;
    }
    let row_count = table_rows.len().saturating_sub(1);
    let preview_columns: Vec<String> = columns.iter().take(4).cloned().collect();
    let remaining = columns.len().saturating_sub(preview_columns.len());
    let columns_preview = if remaining > 0 {
        format!("{} … +{remaining}", preview_columns.join(", "))
    } else {
        preview_columns.join(", ")
    };

    Some(format!(
        "{} · cols: {}",
        pluralize_with_count(row_count, "row", "rows"),
        truncate_line(&columns_preview, 60)
    ))
}

fn summarize_json_output(output: &str) -> Option<String> {
    let trimmed = output.trim();
    if trimmed.is_empty() || (!trimmed.starts_with('{') && !trimmed.starts_with('[')) {
        return None;
    }
    let value: Value = serde_json::from_str(trimmed).ok()?;
    match value {
        Value::Object(map) => {
            let mut all_keys: Vec<&str> = map.keys().map(String::as_str).collect();
            all_keys.sort_unstable();
            let keys: Vec<&str> = all_keys.into_iter().take(4).collect();
            let remaining = map.len().saturating_sub(keys.len());
            let key_preview = if keys.is_empty() {
                "no keys".to_string()
            } else if remaining > 0 {
                format!("{} … +{remaining}", keys.join(", "))
            } else {
                keys.join(", ")
            };
            Some(format!(
                "json object · keys: {}",
                truncate_line(&key_preview, 60)
            ))
        }
        Value::Array(items) => {
            let count = items.len();
            let mut object_keys: Vec<&str> = items
                .first()
                .and_then(Value::as_object)
                .map(|obj| obj.keys().map(String::as_str).collect())
                .unwrap_or_default();
            object_keys.sort_unstable();
            object_keys.truncate(4);
            if object_keys.is_empty() {
                Some(format!(
                    "json array · {}",
                    pluralize_with_count(count, "item", "items")
                ))
            } else {
                let remaining = items
                    .first()
                    .and_then(Value::as_object)
                    .map(|obj| obj.len().saturating_sub(object_keys.len()))
                    .unwrap_or(0);
                let key_preview = if remaining > 0 {
                    format!("{} … +{remaining}", object_keys.join(", "))
                } else {
                    object_keys.join(", ")
                };
                Some(format!(
                    "json array · {} · keys: {}",
                    pluralize_with_count(count, "item", "items"),
                    truncate_line(&key_preview, 40)
                ))
            }
        }
        _ => None,
    }
}

fn summarize_web_fetch_output(output: &str) -> Option<String> {
    let trimmed = output.trim();
    if trimmed.is_empty() {
        return None;
    }

    let parsed = serde_json::from_str::<serde_json::Value>(trimmed).ok();
    let json_title = parsed
        .as_ref()
        .and_then(|v| v.get("metadata"))
        .and_then(|m| m.get("title"))
        .and_then(serde_json::Value::as_str)
        .map(ToString::to_string);
    let summary_source = parsed
        .as_ref()
        .and_then(|v| v.get("content"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or(trimmed);

    let mut non_empty_lines = summary_source
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();
    if non_empty_lines == 0 {
        non_empty_lines = trimmed
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count();
        if non_empty_lines == 0 {
            return None;
        }
    }

    let markdown_title = summary_source.lines().find_map(|line| {
        let line = line.trim();
        line.strip_prefix("# ")
            .map(str::trim)
            .filter(|title| !title.is_empty())
            .map(ToString::to_string)
    });

    let html_title = {
        let lower = summary_source.to_ascii_lowercase();
        let start = lower.find("<title>");
        let end = lower.find("</title>");
        match (start, end) {
            (Some(start), Some(end)) if end > start + "<title>".len() => Some(
                summary_source[start + "<title>".len()..end]
                    .trim()
                    .to_string(),
            ),
            _ => None,
        }
    };

    let title = json_title.or(markdown_title).or(html_title);
    match title {
        Some(title) => Some(format!(
            "{} · {}",
            truncate_line(&title, 60),
            pluralize_with_count(non_empty_lines, "line", "lines")
        )),
        None => Some(format!(
            "{} fetched",
            pluralize_with_count(non_empty_lines, "line", "lines")
        )),
    }
}

/// Format error message for tool failures with helpful context.
/// Extracts relevant info from common error patterns.
fn format_tool_error_summary(tool: &str, output: &str) -> String {
    astra_turn_core::headless_tool_status_display::tool_error_summary(tool, output)
}

/// Bold+magenta prefix + plain rest (same accent as `Running skill:` / `MCP`).
#[inline]
fn magenta_bold_tool_prefix(prefix: &str, rest: &str) -> String {
    format!("{}{}", prefix.magenta().bold(), rest)
}

/// Try `description.strip_prefix` for each prefix in `prefixes_longest_first` (must be ordered
/// longest-first so e.g. `Git diff --staged ` wins over `Git diff `).
fn style_prefix_longest_first(
    description: &str,
    prefixes_longest_first: &[&str],
) -> Option<String> {
    for p in prefixes_longest_first {
        if let Some(rest) = description.strip_prefix(p) {
            return Some(magenta_bold_tool_prefix(p, rest));
        }
    }
    None
}

/// Sorts `prefixes` by length (longest first), then matches. For a single prefix, no allocation.
fn style_first_matching_prefix(description: &str, prefixes: &[&str]) -> Option<String> {
    match prefixes {
        [] => None,
        [only] => description
            .strip_prefix(only)
            .map(|rest| magenta_bold_tool_prefix(only, rest)),
        _ => {
            let mut sorted: Vec<&str> = prefixes.to_vec();
            sorted.sort_by_key(|p| std::cmp::Reverse(p.len()));
            style_prefix_longest_first(description, &sorted)
        }
    }
}

/// Apply bold+magenta styling to tool description verb prefixes (Read/Edit/Git/shell/…),
/// aligned with `Running skill:` and `MCP`.
pub(crate) fn style_tool_description(tool: &str, description: &str) -> String {
    if tool == "skill" {
        if let Some(rest) = description.strip_prefix("Running skill:") {
            return magenta_bold_tool_prefix("Running skill:", rest);
        }
    } else if tool.starts_with("mcp_") {
        if let Some(rest) = description.strip_prefix("MCP") {
            return magenta_bold_tool_prefix("MCP", rest);
        }
    }

    // Exact short Git lines (must not be split by the catch-all `Git ` prefix).
    match description {
        "Git status" | "Git log" | "Git contributors" | "Git stash" | "Git diff"
        | "Git diff --staged" => {
            return description.magenta().bold().to_string();
        }
        _ => {}
    }

    match tool {
        "read_file" => {
            if let Some(s) = style_first_matching_prefix(description, &["Reading: "]) {
                return s;
            }
        }
        "write_file" => {
            if let Some(s) = style_first_matching_prefix(description, &["Writing: "]) {
                return s;
            }
        }
        "str_replace" | "multi_edit" => {
            if let Some(s) = style_first_matching_prefix(description, &["Editing: "]) {
                return s;
            }
        }
        "delete_file" => {
            if let Some(s) = style_first_matching_prefix(description, &["Deleting: "]) {
                return s;
            }
        }
        "list_dir" => {
            if let Some(s) = style_first_matching_prefix(description, &["Listing: "]) {
                return s;
            }
        }
        "grep" | "search" => {
            if let Some(s) = style_first_matching_prefix(description, &["Grep: "]) {
                return s;
            }
        }
        "glob" => {
            if let Some(s) = style_first_matching_prefix(description, &["Glob: "]) {
                return s;
            }
        }
        "bash" | "shell" | "shell_exec" => {
            if let Some(rest) = description.strip_prefix("$ ") {
                return magenta_bold_tool_prefix("$ ", rest);
            }
        }
        "powershell" => {
            if let Some(rest) = description.strip_prefix("PS> ") {
                return magenta_bold_tool_prefix("PS> ", rest);
            }
        }
        "web_fetch" => {
            if let Some(s) = style_first_matching_prefix(description, &["Fetching: "]) {
                return s;
            }
        }
        "web_search" => {
            if let Some(s) = style_first_matching_prefix(description, &["Searching web: "]) {
                return s;
            }
        }
        "hover_info" => {
            if let Some(s) = style_first_matching_prefix(description, &["Hover info at "]) {
                return s;
            }
        }
        "type_hierarchy" => {
            if let Some(s) = style_first_matching_prefix(description, &["Type hierarchy for "]) {
                return s;
            }
        }
        "symbol_search" => {
            if let Some(s) = style_first_matching_prefix(description, &["Search symbol "]) {
                return s;
            }
        }
        "find_definition" => {
            if let Some(s) = style_first_matching_prefix(description, &["Find definition of "]) {
                return s;
            }
        }
        "find_references" => {
            if let Some(s) = style_first_matching_prefix(description, &["Find references to "]) {
                return s;
            }
        }
        "symbols" => {
            if let Some(s) = style_first_matching_prefix(description, &["Get symbols in "]) {
                return s;
            }
        }
        "call_graph" => {
            if let Some(s) = style_first_matching_prefix(description, &["Call graph for "]) {
                return s;
            }
        }
        "rename_symbol" => {
            if let Some(s) = style_first_matching_prefix(description, &["Rename symbol "]) {
                return s;
            }
        }
        "dead_code" => {
            if let Some(s) = style_first_matching_prefix(description, &["Find dead code: "]) {
                return s;
            }
        }
        "extract_members" => {
            if let Some(s) = style_first_matching_prefix(description, &["Extract members: "]) {
                return s;
            }
        }
        "lsp" => {
            if let Some(s) = style_first_matching_prefix(description, &["LSP: "]) {
                return s;
            }
        }
        "reflect" => {
            if let Some(s) = style_first_matching_prefix(description, &["Reflecting: "]) {
                return s;
            }
        }
        "run_chain" => {
            if let Some(s) = style_first_matching_prefix(description, &["Running chain: "]) {
                return s;
            }
        }

        "get_agent_info" => {
            if let Some(s) = style_first_matching_prefix(description, &["Getting agent info: "]) {
                return s;
            }
        }
        _ => {}
    }

    description.to_string()
}

fn panic_payload_summary(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

fn edge_tool_outcome_status(outcome: &crate::edge_tools::ToolExecutionOutcome) -> &'static str {
    edge_tool_result_status(outcome.is_error, outcome.tool_result_fields.as_ref())
}

/// Preserve specific errors/cancellation, while projecting consistent
/// pre-start facts through both sequential and batch result publication.
fn edge_tool_terminal_status<'a>(status: &'a str, fields: Option<&Map<String, Value>>) -> &'a str {
    if status != "cancelled"
        && tool_result_status_is_failure(status)
        && astra_tools::execution_outcome::execution_was_not_started(fields)
    {
        "rejected"
    } else {
        status
    }
}

fn edge_tool_result_status(is_error: bool, fields: Option<&Map<String, Value>>) -> &'static str {
    if !is_error {
        "completed"
    } else if fields.is_some_and(|fields| {
        fields.get("status").and_then(Value::as_str) == Some("cancelled")
            && fields.get("error_kind").and_then(Value::as_str) == Some("cancelled")
    }) {
        "cancelled"
    } else {
        edge_tool_terminal_status("failed", fields)
    }
}

fn normalize_sandbox_denied_outcome(
    outcome: &mut crate::edge_tools::ToolExecutionOutcome,
) -> Option<String> {
    let fields = outcome.tool_result_fields.as_ref()?;
    if !outcome.is_error
        || fields.get("error_kind").and_then(Value::as_str)
            != Some(crate::sandbox_retry::SANDBOX_DENIED_ERROR_KIND)
        || !astra_tools::execution_outcome::execution_was_rejected(Some(fields))
    {
        return None;
    }
    let message =
        crate::sandbox_retry::sandbox_denied_message_from_result(&outcome.output, Some(fields))?
            .into_owned();
    outcome.tool_result_fields = Some(
        crate::sandbox_retry::merge_sandbox_denied_tool_result_fields(
            outcome.tool_result_fields.take(),
            &message,
        ),
    );
    outcome.output = format!("Error: {message}");
    outcome.is_error = true;
    Some(message)
}

fn note_sandbox_retry_unavailable(
    outcome: &mut crate::edge_tools::ToolExecutionOutcome,
    cancelled: bool,
) {
    if normalize_sandbox_denied_outcome(outcome).is_some() {
        outcome.output.push_str(if cancelled {
            " (sandbox retry cancelled)"
        } else {
            " (sandbox retry deadline expired)"
        });
    }
}

async fn catch_tool_execution_panic<F>(future: F) -> (crate::edge_tools::ToolExecutionOutcome, u64)
where
    F: Future<Output = crate::edge_tools::ToolExecutionOutcome>,
{
    let t0 = Instant::now();
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(output) => (output, t0.elapsed().as_millis() as u64),
        Err(payload) => (
            crate::edge_tools::ToolExecutionOutcome {
                sandbox_approval_scope: None,
                output: format!(
                    "Tool execution panicked: {}",
                    panic_payload_summary(payload.as_ref())
                ),
                tool_result_fields: None,
                is_error: true,
            },
            t0.elapsed().as_millis() as u64,
        ),
    }
}

pub(crate) async fn execute_with_invocation_metadata_responsive(
    executor: std::sync::Arc<crate::edge_tools::ToolExecutor>,
    tool_name: String,
    args: Value,
    invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
    cancel_token: Option<tokio_util::sync::CancellationToken>,
) -> crate::edge_tools::ToolExecutionOutcome {
    if crate::edge_tools::is_native_collaborator_tool(&tool_name) {
        return crate::edge_tools::ToolExecutionOutcome::error(
            "Native collaborators require canonical child dispatch with an immutable execution grant, not a root tool callback".into(),
        );
    }
    // Only Windows PowerShell needs the blocking adapter. Bash already
    // offloads its child while the async executor owns the workspace lease.
    if cfg!(windows) && tool_name == "powershell" {
        let executor_for_blocking = std::sync::Arc::clone(&executor);
        let tool_for_blocking = tool_name.clone();
        let args_for_blocking = args.clone();
        let cancel_for_blocking = cancel_token.clone();
        // `spawn_blocking` requires a `'static` closure, while invocation metadata
        // borrows the provider/request buffers.  Own the small identity strings
        // for the duration of the blocking call and reconstruct the borrowed
        // envelope inside the closure.  The original envelope remains available
        // for the defensive async fallback below.
        let run_id_for_blocking = invocation.run_id.map(str::to_owned);
        let turn_chain_id_for_blocking = invocation.turn_chain_id.map(str::to_owned);
        let tool_call_id_for_blocking = invocation.tool_call_id.map(str::to_owned);
        let admission_source_for_blocking = invocation.admission_source;
        let blocking_outcome = tokio::task::spawn_blocking(move || {
            let invocation_for_blocking = astra_tools::tool_engine::ToolInvocationMetadata {
                admission_deadline: invocation.admission_deadline,
                observation_deadline: invocation.observation_deadline,
                foreground_wait_epoch: None,
                run_id: run_id_for_blocking.as_deref(),
                turn_chain_id: turn_chain_id_for_blocking.as_deref(),
                tool_call_id: tool_call_id_for_blocking.as_deref(),
                admission_source: admission_source_for_blocking,
                expected_control_epoch: None,
                command_timeout_cap_ms: invocation.command_timeout_cap_ms,
                delegation_model_admission: None,
            };
            executor_for_blocking.execute_blocking_shell_tool(
                &tool_for_blocking,
                &args_for_blocking,
                invocation_for_blocking,
                cancel_for_blocking.as_ref(),
            )
        })
        .await;
        match blocking_outcome {
            Ok(Some(outcome)) => return outcome,
            Ok(None) => {}
            Err(join_error) => {
                return crate::edge_tools::ToolExecutionOutcome::error(format!(
                    "Tool execution panicked: {join_error}"
                ));
            }
        }
    }
    executor
        .execute_with_invocation_metadata_cancelable(
            &tool_name,
            &args,
            invocation,
            cancel_token.as_ref(),
        )
        .await
}

fn is_agent_control_preview(preview: &str) -> bool {
    [
        "Spawn agent:",
        "Get agent result:",
        "Send message:",
        "Running chain:",
        "Delegating:",
    ]
    .iter()
    .any(|prefix| preview.starts_with(prefix))
}

/// Human-friendly tool description from a `ToolCallRecord`'s name + args_preview.
/// Mirrors `format_tool_description_with_output` but works without full args JSON.
pub(crate) fn format_tool_display_from_preview(name: &str, args_preview: Option<&str>) -> String {
    let preview = args_preview.unwrap_or("");
    match name {
        "bash" | "shell_exec" => format!("$ {preview}"),
        "powershell" => format!("PS> {preview}"),
        "read_file" => format!("Reading: {preview}"),
        "write_file" => format!("Writing: {preview}"),
        "str_replace" | "multi_edit" => format!("Editing: {preview}"),
        "delete_file" => format!("Deleting: {preview}"),
        "list_dir" => format!("Listing: {preview}"),
        "grep" => format!("Grep: {preview}"),
        "glob" => format!("Glob: {preview}"),

        "find_definition" => format!("Find definition of {preview}"),
        "find_references" => format!("Find references to {preview}"),
        "symbol_search" => format!("Search symbol {preview}"),
        "symbols" => format!("Get symbols in {preview}"),
        "call_graph" => format!("Call graph for {preview}"),
        "hover_info" => format!("Hover info at {preview}"),
        "type_hierarchy" => format!("Type hierarchy for {preview}"),
        "rename_symbol" => format!("Rename symbol {preview}"),
        "dead_code" => format!("Find dead code: {preview}"),
        "extract_members" => format!("Extract members: {preview}"),
        "lsp" => format!("LSP: {preview}"),
        "web_fetch" => format!("Fetching: {preview}"),
        "web_search" => format!("Searching web: \"{preview}\""),

        "session" => format!("Session: {preview}"),
        "agent" => {
            if is_agent_control_preview(preview) {
                preview.to_string()
            } else {
                format!("Agent: {preview}")
            }
        }
        "introspect" => "Introspecting…".to_string(),
        "get_agent_info" => format!("Getting agent info: {preview}"),
        "reflect" => format!("Reflecting: \"{preview}\""),
        "run_chain" => format!("Running chain: {preview}"),
        "rollback_file_edits" => format!("Revert file edits: {preview}"),
        "rollback_database_snapshots" => format!("Revert DB snapshots: {preview}"),
        "send_message" => format!("Send message: {preview}"),
        "env" => format!("Env: {preview}"),
        "adjust_config" => format!("Adjust config: {preview}"),
        "compress_context" => format!("Compress context: {preview}"),
        "rollback_session_state" => format!("Rollback session state: {preview}"),
        "ask_user" => format!("Asking user: \"{preview}\""),
        "sleep" => format!("Sleeping: {preview}"),
        "tool_search" => format!("Activating tools: {preview}"),
        "enter_plan_mode" => format!("Enter plan mode: \"{preview}\""),
        "exit_plan_mode" => "Exit plan mode".to_string(),
        "mo_query" => format!("MatrixOne query: \"{preview}\""),
        // `memory` is action-aware; when we only have the preview string (not the
        // parsed args), surface it generically. Callers that have the full args
        // object should use the richer `format_tool_description_with_output`
        // path which dispatches on `action`.
        "memory" => {
            if preview.is_empty() {
                "Memory".to_string()
            } else {
                format!("Memory: {preview}")
            }
        }
        "skill" => format!("Running skill: {preview}"),
        "discover_skills" => format!("Discovering skills: \"{preview}\""),
        other if other.starts_with("mcp_") => {
            let rest = &other[4..];
            if let Some(sep) = rest.find('_') {
                format!("MCP {} {preview}", &rest[..sep])
            } else {
                format!("MCP {rest}")
            }
        }
        _ => {
            if preview.is_empty() {
                name.to_string()
            } else {
                format!("{name}: {preview}")
            }
        }
    }
}

/// An optional observation must never stall the execution owner on terminal IO.
fn render_runtime_wait_observation(waiting: bool) {
    let message = if waiting {
        "Agent input wait started (last report)."
    } else {
        "Agent input wait ended."
    };
    let _ = crate::cli::stream::output_sink::try_write_stderr_line(message);
}

fn apply_sse_render_effects(
    effects: Vec<SseRenderEffect>,
    render: &mut StreamRenderState,
    policy: RenderPolicy,
) {
    if policy.is_silent() {
        return;
    }
    for effect in effects {
        match effect {
            SseRenderEffect::SystemWarning(message) => eprintln!("{}", message.yellow()),
            SseRenderEffect::GuidanceDisposition { .. } => {}
            SseRenderEffect::RuntimeWait { waiting } => render_runtime_wait_observation(waiting),
            SseRenderEffect::StreamText { text: s, .. } => {
                if let Some(md) = &mut render.md {
                    md.push(&s);
                } else {
                    stdout_print!("{s}");
                    let _ = crate::cli::stream::output_sink::flush_stdout();
                    render.track_output(&s);
                }
            }
            SseRenderEffect::StopThinkingSpinner => render.stop_thinking(),
            SseRenderEffect::StartThinkingSpinner => render.start_thinking(),
            SseRenderEffect::ThinkingPreviewChunk { text: s, .. } => {
                render.push_thinking_preview_chunk(&s)
            }
        }
    }
}

/// Consume one /chat/stream SSE stream, render text deltas, collect tool_calls.
///
/// Delegates protocol parsing to runtime's [`consume_sse_stream_cancellable`]; CLI-specific
/// rendering, tool execution, and approval prompts are handled by [`CliSseStreamHost`].
///
/// Terminal output is controlled by `render_policy`:
/// - [`RenderPolicy::Silent`]: no terminal output at all.
/// - [`RenderPolicy::FinalOnly`]: suppressed during streaming; one-shot render if final turn.
/// - [`RenderPolicy::Stream`] / [`RenderPolicy::PlanDecompose`]: full or plan-mode rendering.
///
/// If `cancel_token` is provided, the stream can be cancelled mid-flight by triggering the token.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn consume_turn_sse(
    prep_line: ChatTurnPrepLineGuard,
    resp: astra_thin_client::HttpResponse,
    chat_action_admitted: bool,
    render_md: bool,
    term_width: usize,
    render_policy: RenderPolicy,
    explain_analyze_enabled: bool,
    edge: Option<EdgeSseContext<'_>>,
    pre_clear_lines: usize,
    auth_owner: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    cancel_token: Option<&tokio_util::sync::CancellationToken>,
    stream_json_exchange: Option<crate::cli::stream::stream_json::StreamJsonExchange>,
) -> TurnResult {
    // Release the payload/HTTP prep line here so TTFT (`on_before_sse_read_loop`) can take over
    // on the same stderr row without a multi‑hundred‑ms blank gap.
    drop(prep_line);

    // Convert reqwest byte stream to runtime's generic chunk type
    let mut byte_stream = Box::pin(
        resp.bytes_stream()
            .map(|r| r.map(|b| b.to_vec()).map_err(|e| e.to_string())),
    );

    // Delegate to runtime's generic SSE consumer with the appropriate host
    let idle = stream_idle_timeout();
    let (
        mut sse_result,
        edge_tool_round,
        mut md_renderer,
        lines_written,
        auth_failure,
        callback_failure,
        callback_failure_run_id,
        request_session_lease_failure,
        refreshed_token,
        output_transport_failure,
        pending_reliable_stream_event,
        pending_superseded_approval_notice,
        pending_explain_analyze_snapshot,
        observer_failure,
    ) = if let Some(mut ctx) = edge {
        // The stream owns a child scope even when the caller supplies a
        // reusable turn/session token. A durable terminal may cancel this
        // physical Edge execution, but must never fan cancellation out to a
        // sibling stream or a later user turn.
        let physical_stream_cancel = ctx
            .cancel_token
            .map(tokio_util::sync::CancellationToken::child_token)
            .unwrap_or_default();
        ctx.cancel_token = Some(&physical_stream_cancel);
        let original_token = ctx.token.to_string();
        let mut host = CliSseStreamHost::from_edge_ctx_with_auth(
            ctx,
            term_width,
            render_md && !render_policy.suppress_text(),
            auth_owner,
        );
        host.observer.explain_analyze_enabled = explain_analyze_enabled;
        host.observer.stream_json_exchange = stream_json_exchange;
        // pre_clear_lines only applies to non-md fallback path.
        if host.render().md.is_none() {
            host.render().lines_written = pre_clear_lines;
        }
        let (mut result, abort) = consume_sse_stream_cancellable(
            &mut byte_stream,
            &mut host,
            idle,
            Some(&physical_stream_cancel),
            None,
        )
        .await;
        if explain_analyze_enabled && abort.is_some() {
            // An interrupted physical stream cannot establish complete
            // Explain Analyze coverage. Mark that fact explicitly and emit a
            // terminal snapshot even when the accumulator is empty, so a
            // TUI that saw only a live prefix never freezes it as complete.
            let events = result.accum.explain_analyze_events.clone();
            let snapshot = match (abort, result.accum.run_id.as_ref()) {
                (
                    Some(
                        astra_core::ErrorKind::StreamTransport | astra_core::ErrorKind::StreamIdle,
                    ),
                    Some(run_id),
                ) if !result.accum.explain_analyze_degraded => {
                    chat_stream::StreamEvent::ExplainAnalyzeRecovery {
                        run_id: run_id.clone(),
                        events,
                        complete: false,
                    }
                }
                _ => chat_stream::StreamEvent::ExplainAnalyzeSnapshot {
                    events,
                    delivery_degraded: true,
                },
            };
            result.accum.explain_analyze_degraded = true;
            host.observer.emit_reliable_stream_event(snapshot).await;
        }
        // The consumer owns every local result together with its producer
        // scope. Child observations and the foreground turn borrow from that
        // collection instead of merging a second copy by request ID.
        let scoped_results = std::mem::take(&mut result.tool_results);
        if abort.is_some() || host.callback_delivery_closed() {
            host.journal_child_callback_observations(
                &scoped_results,
                "Interrupted callback lane; local tool observations, not Server settlement.",
            );
        } else {
            host.journal_child_callback_observations(
                scoped_results.iter().filter(|result| result.local_only),
                "Local pre-execution rejection; no Server callback was sent.",
            );
        }
        let edge_tool_round = scoped_results
            .into_iter()
            .filter(|result| host.scoped_result_belongs_to_foreground(result))
            .collect();
        let lw = host.render().lines_written;
        let md = host.render().md.take();
        let auth_failure = host.auth_failure;
        let callback_failure = host.callback_failure.take();
        let callback_failure_run_id = host.callback_failure_run_id.clone();
        let request_session_lease_failure =
            host.request_session_execution_lease
                .as_ref()
                .and_then(|lease| {
                    lease
                        .validate_terminal_identity(result.accum.session_id.as_deref())
                        .err()
                });
        let refreshed_token = (host.token != original_token).then(|| host.token.clone());
        let output_transport_failure = host.observer.output_transport_failure;
        let pending_reliable_stream_event = host.observer.pending_reliable_stream_event.take();
        host.shared.try_flush_superseded_approval_notice();
        let pending_superseded_approval_notice = (*astra_core::sync_poison::recover_mutex_lock(
            &host.shared.pending_superseded_approval_notice,
        ))
        .then(|| chat_stream::StreamEvent::SystemInfo(SUPERSEDED_APPROVAL_NOTICE.into()));

        let pending_explain_analyze_snapshot =
            host.observer.pending_explain_analyze_snapshot.take();
        let observer_failure = StreamObserverFailure::from_raw(
            host.observer_failure
                .load(std::sync::atomic::Ordering::Acquire),
        );
        (
            result,
            edge_tool_round,
            md,
            lw,
            auth_failure,
            callback_failure,
            callback_failure_run_id,
            request_session_lease_failure,
            refreshed_token,
            output_transport_failure,
            pending_reliable_stream_event,
            pending_superseded_approval_notice,
            pending_explain_analyze_snapshot,
            observer_failure,
        )
    } else {
        debug_assert!(
            stream_json_exchange.is_none(),
            "stream-json protocol observation requires the CLI edge SSE host"
        );
        let mut render = StreamRenderState::with_term_width(
            term_width,
            render_md && !render_policy.suppress_text(),
            false,
        );
        if render.md.is_none() {
            render.lines_written = pre_clear_lines;
        }
        let mut host = NoopSseStreamHost::default();
        let (mut result, _abort) =
            consume_sse_stream_cancellable(&mut byte_stream, &mut host, idle, cancel_token, None)
                .await;
        let lw = render.lines_written;
        let md = render.md.take();
        let tool_results = std::mem::take(&mut result.tool_results);
        (
            result,
            tool_results,
            md,
            lw,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
    };
    let request_session_lease_failed = request_session_lease_failure.is_some();
    let callback_failure = callback_failure.or_else(|| {
        auth_failure.then(|| {
            astra_core::ClassifiedError::new(astra_core::ErrorKind::Auth, EDGE_AUTH_FAILURE_MESSAGE)
        })
    });
    // Preserve both observations if the lease and callback fail together.
    let delivery_failure = match (request_session_lease_failure, callback_failure.as_ref()) {
        (Some(lease), callback) => {
            let mut message = lease.message;
            if let Some(callback) = callback {
                message.push('\n');
                message.push_str(&callback.message);
            }
            Some(astra_core::ClassifiedError::new(lease.kind, message))
        }
        (None, callback) => callback.cloned(),
    };
    apply_edge_callback_failure_result(&mut sse_result.accum, delivery_failure.clone());
    if let Some(failure) = observer_failure
        && delivery_failure.is_none()
        && output_transport_failure.is_none()
        && !cancel_token.is_some_and(|token| token.is_cancelled())
        && !sse_result
            .accum
            .run_terminal
            .as_ref()
            .is_some_and(|terminal| terminal.status.is_unsuccessful())
        && sse_result.accum.error_kind.is_none_or(|kind| {
            matches!(
                kind,
                astra_core::ErrorKind::StreamTransport | astra_core::ErrorKind::Cancelled
            )
        })
    {
        sse_result.accum.error_kind = Some(astra_core::ErrorKind::StreamTransport);
        sse_result.accum.error_code = Some(failure.code().into());
        sse_result.accum.error_message = Some(
            "The stream observer stopped accepting events. The server run may still be active; inspect the session before retrying.".into(),
        );
    }
    let callback_failure_run_id = callback_failure_run_id.or_else(|| {
        request_session_lease_failed
            .then(|| sse_result.accum.run_id.clone())
            .flatten()
    });

    let mut result = TurnResult {
        core: sse_result.accum,
        ttft_ms: sse_result.ttft_ms,
        edge_tool_round,
        refreshed_token,
        delivery_failure,
        callback_failure,
        callback_failure_run_id,
        output_transport_failure,
        pending_reliable_stream_event,
        pending_superseded_approval_notice,
        pending_explain_analyze_snapshot,
    };
    sanitize_final_stream_text(&mut result, chat_action_admitted);

    if render_policy.suppress_text() {
        // Silent / FinalOnly / PlanDecompose: text rendering is deferred to the
        // agentic loop via `host.render_final_text()`. No rendering here.
        return result;
    }

    // ─── Finalize incremental markdown ───────────────────────────────────
    // Text rendering is deferred to the agentic loop via
    // `host.render_final_text()`. This prevents text leakage when stop-hooks
    // or factual retries cause the loop to continue after a text-only turn.
    //
    // Tool turns: discard any rendered state (thinking spinners, etc.)
    // Non-tool turns: nothing to discard — text was buffered, not rendered.
    let has_any_tool_work = turn_has_tool_work(&result);
    if has_any_tool_work {
        // Tool turn — discard any incremental rendering state
        if let Some(md) = &mut md_renderer {
            md.discard_and_reset();
        } else if lines_written > 0 && io::stdout().is_terminal() {
            let _ = crate::cli::stream::output_sink::write_stdout_operation(|stdout| {
                execute!(
                    stdout,
                    cursor::MoveUp(lines_written as u16),
                    cursor::MoveToColumn(0),
                    terminal::Clear(terminal::ClearType::FromCursorDown)
                )
            });
        }
    }
    // Non-tool turns: text is NOT rendered here. It will be rendered by
    // the agentic loop host when it confirms this is the final answer.

    result
}

/// Used by `main` test module and stream_render unit tests; production path is [`consume_turn_sse`].
pub(crate) fn dispatch_turn_event_block(
    block: &str,
    result: &mut TurnResult,
    render: &mut StreamRenderState,
    policy: RenderPolicy,
    pending_edge: &mut Vec<ChatTurnEdgePending>,
) {
    let effects = dispatch_chat_turn_sse_event_block(block, &mut result.core, pending_edge);
    apply_sse_render_effects(effects, render, policy);
}

fn turn_has_tool_work(result: &TurnResult) -> bool {
    result.has_tool_calls || !result.edge_tool_round.is_empty()
}

fn sanitize_final_stream_text(result: &mut TurnResult, chat_action_admitted: bool) {
    // The matching HTTP action receipt and owner-stamped root terminal let
    // scoped delivery and local continuation use the recorded answer verbatim.
    if chat_action_admitted
        && result.core.observed_root_terminal().is_some()
        && let Some(text) = &result.core.recorded_run_output.text
    {
        result.core.full_text.clone_from(text);
        return;
    }
    let has_tool_work = turn_has_tool_work(result)
        || result
            .core
            .server_execution_summary
            .as_ref()
            .is_some_and(|summary| summary.tool_calls_count > 0)
        || result
            .core
            .run_total_tool_calls
            .is_some_and(|count| count > 0);
    sanitize_observed_stream_text(&mut result.full_text, has_tool_work);
}

pub(crate) fn sanitize_observed_stream_text(text: &mut String, has_tool_work: bool) {
    if !text.contains('<') {
        return;
    }
    // Mixed native and XML tool turns can contain degraded call markup.
    // Inspect it before removing reasoning tags: that cleanup can join lines
    // or remove parameter fragments the tool-call parser needs as evidence.
    // Ordinary responses may legitimately discuss <invoke>.
    if has_tool_work {
        *text = astra_turn_core::xml_tool_call_fallback::strip_degraded_tool_calls(text);
    }
    streaming_md::strip_xml_tags_inplace(text);
}

/// Record successful loading consistently with the server skill path.
/// Failed executions keep their original error and do not grant topology.
fn finalize_cli_skill_execution(
    resolver: &dyn astra_skills::traits::SkillResolver,
    skill_name: &str,
    executed: astra_runtime::turn::skill_tool::SkillCallResult,
) -> (String, Option<String>, bool) {
    let effective_success = executed
        .verification
        .as_ref()
        .map(|verification| verification.all_required_passed)
        .unwrap_or(executed.success);
    if !effective_success {
        return (executed.output, None, false);
    }
    let topology = resolver.execution_topology(skill_name).map(|topology| {
        match topology {
            astra_skills::manifest::SkillExecutionTopology::Primary => "primary",
            astra_skills::manifest::SkillExecutionTopology::ParallelSubruns => "parallel_subruns",
        }
        .to_string()
    });
    (
        append_skill_loaded_marker(&executed.output, skill_name),
        topology,
        true,
    )
}

fn append_skill_loaded_marker(result: &str, skill_name: &str) -> String {
    // Sanitize: allowlist to a conservative set of filename-safe
    // characters. A malicious skill registry entry could otherwise
    // use path-like names (`../evil`) or Unicode line separators
    // (U+2028 / U+2029, which `is_control` does NOT catch) to
    // impersonate a different skill in LLM-visible output. Anything
    // outside the allowlist is replaced with `_`.
    // The allowlist already rejects every XML-special character
    // (`<`, `>`, `&`, `"`, `'`) by replacing it with `_`, so no
    // subsequent XML-escape pass is needed — and adding one would be
    // dead code that falsely suggests the allowlist is permissive.
    let safe_name: String = skill_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':' | '/') {
                c
            } else {
                '_'
            }
        })
        .collect();
    // Belt-and-suspenders: make the allowlist's XML-safety guarantee
    // a runtime invariant, so any future relaxation of the allowlist
    // that lets an XML-special char slip through trips tests
    // immediately instead of silently enabling tag breakout.
    debug_assert!(
        !safe_name
            .chars()
            .any(|c| matches!(c, '<' | '>' | '&' | '"' | '\'')),
        "allowlist must reject every XML-special character; got {safe_name:?}"
    );
    format!("{result}\n\n<skill-loaded name=\"{safe_name}\"/>")
}

#[cfg(test)]
#[path = "mcp_result_tests.rs"]
mod mcp_result_tests;

pub(crate) fn guidance_disposition_event(
    intent: astra_turn_core::chat_turn_sse_dispatch::StreamAppliedUserIntent,
    status: astra_turn_types::UserIntentStatus,
) -> Option<crate::cli::chat_stream::StreamEvent> {
    use crate::cli::chat_stream::StreamEvent;
    use astra_turn_types::UserIntentStatus;
    let astra_turn_core::chat_turn_sse_dispatch::StreamAppliedUserIntent {
        intent_id,
        delivery,
        event_index,
        content,
    } = intent;
    match status {
        UserIntentStatus::Applied => Some(StreamEvent::UserIntentApplied {
            intent_id,
            delivery,
            status,
            event_index,
            content,
        }),
        UserIntentStatus::Returned => Some(StreamEvent::UserIntentReturned {
            intent_id,
            delivery,
            status,
            event_index,
            content,
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ApprovalMemoryAction, ChatTurnEdgePending, ChatTurnSseAccum, CliSseStreamHost,
        DEFAULT_TOOL_OUTPUT_EVENT_LIMIT, EdgeSseContext, EdgeToolExecResult, PostApprovalError,
        PostToolResultError, RecordedApprovalDecision, RenderPolicy, SseRenderEffect,
        StreamRenderState, ToolBatchRequest, ToolOutputSummary, ToolOutputSummaryKind,
        ToolResultIdentity, TurnResult, append_skill_loaded_marker,
        apply_edge_callback_failure_result, approval_batch_group_key,
        approval_default_always_scope, approval_memory_action, approval_memory_preview,
        approval_scope_context_for_tool, approval_stale_revalidation_error,
        approval_unavailable_tool_output, catch_tool_execution_panic, dispatch_turn_event_block,
        durable_allow_was_acknowledged, edge_callback_detach_message, edge_callback_error_kind,
        edge_tool_outcome_status, execute_with_invocation_metadata_responsive,
        extract_cli_diff_block, finalize_cli_skill_execution, format_terminal_tool_summary,
        format_tool_display_from_preview, is_edge_auth_failure, normalize_sandbox_denied_outcome,
        recorded_approval_decision, request_token_usage_from_accum, sanitize_final_stream_text,
        server_context_window_policy_from_accum, server_tool_completion_id,
        server_tool_completion_is_authoritative, server_tool_completion_output,
        server_tool_completion_status, server_tool_event_is_client_owned, server_tool_event_owner,
        server_tool_event_requires_provenance, server_tool_start_fields, style_tool_description,
        sync_incremental_accum_state, sync_incremental_tool_result_state,
        terminal_output_failure_for_event, theme, tool_completion_icon,
        tool_completion_is_authoritative, tool_output_event_text, turn_has_tool_work,
        work_task_board_update_from_server_event,
    };
    use crate::cli::chat_stream;
    use crate::cli::cli_config::cli_utils::{CredentialsFile, Profile, save_credentials};
    use crate::cli::stream::streaming_md;
    use astra_services::session_journal::ToolCallDisposition;
    use astra_services::session_journal::{self, JournalDirGuard, JournalEvent, JournalEventType};
    use astra_turn_core::sse_stream_host::{SseEdgeWork, SseStreamHost, SseStreamObserver};
    use astra_turn_core::turn_event_sink::IncrementalTurnState;
    use serde_json::Value;
    use tempfile::tempdir;
    use wiremock::matchers::{body_partial_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn callback_database_failure_precedes_unclassified_transport_loss() {
        for kind in [Some("unknown"), Some("stream_transport"), None] {
            let mut accum = ChatTurnSseAccum::default();
            let mut event = serde_json::json!({"type":"error", "message":"stream closed before run_finished", "error_kind":kind});
            if kind == Some("stream_transport") {
                event["code"] = serde_json::json!("stream_observation_interrupted");
            }
            astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
                &format!("data: {event}\n\n"),
                &mut accum,
                &mut vec![],
            );
            assert_eq!(
                accum.error_kind,
                kind.and_then(astra_core::ErrorKind::parse_tag)
            );
            apply_edge_callback_failure_result(
                &mut accum,
                Some(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::DatabaseError,
                    "The tool-result callback could not reach the database.",
                )),
            );
            assert_eq!(accum.error_kind, Some(astra_core::ErrorKind::DatabaseError));
            let message = accum.error_message.unwrap();
            assert!(message.starts_with("The tool-result callback could not reach the database."));
            assert!(message.contains("stream closed before run_finished"));
        }
    }

    #[test]
    fn callback_failure_preserves_concrete_and_authoritative_causes() {
        use astra_core::ErrorKind;
        for (existing, callback, expected) in [
            (
                ErrorKind::ToolTimeout,
                ErrorKind::DatabaseError,
                ErrorKind::ToolTimeout,
            ),
            (ErrorKind::Auth, ErrorKind::DatabaseError, ErrorKind::Auth),
            (ErrorKind::Unknown, ErrorKind::Unknown, ErrorKind::Unknown),
            (
                ErrorKind::Cancelled,
                ErrorKind::DatabaseError,
                ErrorKind::DatabaseError,
            ),
        ] {
            let mut accum = ChatTurnSseAccum {
                error_kind: Some(existing),
                error_message: Some("selected cause".into()),
                ..Default::default()
            };
            apply_edge_callback_failure_result(
                &mut accum,
                Some(astra_core::ClassifiedError::new(
                    callback,
                    "callback details",
                )),
            );
            assert_eq!(accum.error_kind, Some(expected));
            assert!(
                accum
                    .error_message
                    .as_ref()
                    .unwrap()
                    .contains("callback details")
            );
        }
        for provisional_error in [false, true] {
            let mut accum = ChatTurnSseAccum::default();
            let mut events = vec![
                serde_json::json!({"type":"run_started","run_id":"root","owner_generation":4}),
            ];
            if provisional_error {
                events.push(serde_json::json!({"type":"run_error","run_id":"root","owner_generation":4,"error_kind":"unknown","error":"generic transport fallback"}));
            }
            events.push(serde_json::json!({"type":"run_finished","run_id":"root","owner_generation":4,"status":"failed","error_kind":"unknown","error":"owner-selected cause"}));
            for event in events {
                astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
                    &format!("data: {event}\n\n"),
                    &mut accum,
                    &mut vec![],
                );
            }
            assert!(accum.has_authoritative_failed_terminal());
            assert_eq!(
                accum.run_terminal.as_ref().unwrap().error_kind,
                Some(ErrorKind::Unknown)
            );
            apply_edge_callback_failure_result(
                &mut accum,
                Some(astra_core::ClassifiedError::new(
                    ErrorKind::DatabaseError,
                    "callback details",
                )),
            );
            assert_eq!(accum.error_kind, Some(ErrorKind::Unknown));
            let message = accum.error_message.unwrap();
            assert!(message.starts_with("owner-selected cause"));
            if provisional_error {
                assert!(message.contains("generic transport fallback"));
            }
        }
    }

    #[tokio::test]
    async fn edge_identity_binding_survives_backpressure_and_respects_cancellation() {
        for cancel_while_blocked in [false, true] {
            let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
            let root = tempdir().unwrap();
            let cancel = tokio_util::sync::CancellationToken::new();
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            tx.send(chat_stream::StreamEvent::StatusLine("queued".into()))
                .await
                .unwrap();
            let mut host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &api,
                    token: "unused",
                    executor_id: "unused",
                    executor: std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(
                        root.path(),
                    )),
                    render_policy: RenderPolicy::Silent,
                    perm_manager: None,
                    cancel_token: Some(&cancel),
                    stream_event_tx: Some(tx),
                    stream_event_sink: None,
                    approval_request_tx: None,
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,
                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );
            host.on_session_id("session");
            let accum = ChatTurnSseAccum {
                run_id: Some("run".into()),
                ..Default::default()
            };
            host.on_accum_update(&accum);
            {
                let delivery = host.on_render_effects(vec![]);
                tokio::pin!(delivery);
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(10), &mut delivery)
                        .await
                        .is_err()
                );
                if cancel_while_blocked {
                    cancel.cancel();
                    tokio::time::timeout(std::time::Duration::from_secs(1), delivery)
                        .await
                        .unwrap();
                    assert!(matches!(
                        rx.recv().await,
                        Some(chat_stream::StreamEvent::StatusLine(_))
                    ));
                } else {
                    assert!(matches!(
                        rx.recv().await,
                        Some(chat_stream::StreamEvent::StatusLine(_))
                    ));
                    assert!(
                        tokio::time::timeout(std::time::Duration::from_millis(10), &mut delivery)
                            .await
                            .is_err()
                    );
                    assert!(
                        matches!(rx.recv().await, Some(chat_stream::StreamEvent::SessionBound(id)) if id == "session")
                    );
                    tokio::time::timeout(std::time::Duration::from_secs(1), delivery)
                        .await
                        .unwrap();
                    assert!(
                        matches!(rx.recv().await, Some(chat_stream::StreamEvent::RunBound(id)) if id == "run")
                    );
                }
            }
            host.on_accum_update(&accum);
            host.on_accum_update(&ChatTurnSseAccum {
                run_id: Some("conflict".into()),
                ..Default::default()
            });
            host.on_render_effects(vec![]).await;
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_stream_observer_stops_edge_admission_with_a_precise_error() {
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let root = tempdir().unwrap();
        for closed in [false, true] {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let _keep_open = if closed {
                drop(rx);
                None
            } else {
                tx.send(chat_stream::StreamEvent::StatusLine("occupied".into()))
                    .await
                    .unwrap();
                Some(rx)
            };
            let cancellation = tokio_util::sync::CancellationToken::new();
            let mut host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &api,
                    token: "unused",
                    executor_id: "unused",
                    executor: std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(
                        root.path(),
                    )),
                    render_policy: RenderPolicy::Silent,
                    perm_manager: None,
                    cancel_token: Some(&cancellation),
                    stream_event_tx: Some(tx),
                    stream_event_sink: None,
                    approval_request_tx: None,
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,
                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );
            host.on_render_effects(vec![SseRenderEffect::StreamText {
                model_item_id: Some("prior".into()),
                text: "partial".into(),
            }])
            .await;
            assert!(host.should_abort_edge_work());
            assert!(
                !cancellation.is_cancelled(),
                "observer failure is not user cancellation"
            );
            host.on_accepted_sse_event(&serde_json::json!({"type":"tool_request"}))
                .await
                .expect("an observer failure must not masquerade as invalid SSE");
            assert_eq!(
                host.stream_observer_error(),
                Some(if closed {
                    "stream_observer_closed"
                } else {
                    "stream_observer_backpressure"
                })
            );
        }
    }

    #[tokio::test]
    async fn live_guidance_cannot_overtake_prior_token_at_channel_reserve() {
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let root = tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        tx.send(chat_stream::StreamEvent::StatusLine("one".into()))
            .await
            .unwrap();
        tx.send(chat_stream::StreamEvent::StatusLine("two".into()))
            .await
            .unwrap();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "unused",
                executor_id: "unused",
                executor: std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(root.path())),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: Some(tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        host.on_render_effects(vec![SseRenderEffect::StreamText {
            model_item_id: Some("before".into()),
            text: "old answer".into(),
        }])
        .await;
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
            "data: {\"type\":\"run_started\",\"run_id\":\"root\"}\n\n",
            &mut accum,
            &mut pending,
        );
        let event = serde_json::json!({"type":"user_intent_applied", "run_id":"root", "intent_id":"intent",
            "delivery":"guide_current_run", "status":"applied", "event_index":1, "content":"new direction"});
        let effects = astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
            &format!("data: {event}\n\n"),
            &mut accum,
            &mut pending,
        );
        host.on_render_effects(effects).await;
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::StatusLine(_))
        ));
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::StatusLine(_))
        ));
        assert!(
            matches!(rx.recv().await, Some(chat_stream::StreamEvent::Token { text, .. }) if text == "old answer")
        );
        assert!(
            matches!(rx.recv().await, Some(chat_stream::StreamEvent::UserIntentApplied { intent_id, .. }) if intent_id == "intent")
        );
    }

    #[tokio::test]
    async fn guidance_dispositions_reach_silent_tui_under_backpressure() {
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let root = tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "unused",
                executor_id: "unused",
                executor: std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(root.path())),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: Some(tx.clone()),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let mut accum = ChatTurnSseAccum::default();
        let mut pending = Vec::new();
        let bootstrap = "data: {\"type\":\"run_started\",\"run_id\":\"root\"}\n\n";
        astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
            bootstrap,
            &mut accum,
            &mut pending,
        );
        for (kind, status) in [
            ("user_intent_applied", "applied"),
            ("user_intent_returned", "returned"),
        ] {
            let event = serde_json::json!({"type":kind, "run_id":"root", "intent_id":kind,
                "delivery":"guide_current_run", "status":status, "event_index":7, "content":"guide"});
            let effects =
                astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
                    &format!("data: {event}\n\n"),
                    &mut accum,
                    &mut pending,
                );
            tx.send(chat_stream::StreamEvent::StatusLine("queued".into()))
                .await
                .unwrap();
            let delivery = host.on_render_effects(effects);
            tokio::pin!(delivery);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(10), &mut delivery)
                    .await
                    .is_err()
            );
            assert!(matches!(
                rx.recv().await,
                Some(chat_stream::StreamEvent::StatusLine(_))
            ));
            tokio::time::timeout(std::time::Duration::from_secs(1), delivery)
                .await
                .unwrap();
            let observed = rx.recv().await.unwrap();
            assert!(match observed {
                chat_stream::StreamEvent::UserIntentApplied { intent_id, .. } =>
                    status == "applied" && intent_id == kind,
                chat_stream::StreamEvent::UserIntentReturned { intent_id, .. } =>
                    status == "returned" && intent_id == kind,
                _ => false,
            });
        }
    }

    #[tokio::test]
    async fn hook_config_diagnostics_reach_silent_tui_under_backpressure() {
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let root = tempdir().unwrap();
        std::fs::create_dir(root.path().join(".astra")).unwrap();
        std::fs::write(
            root.path().join(".astra/hooks.json"),
            r#"{"hooks":[{"event":"pre_tool_use","matchr":"SECRET_MATCHER","action":{"type":"shell","command":"echo SECRET_COMMAND"}}]}"#,
        )
        .unwrap();
        let (tools, _) = astra_runtime::skills::hooks::load_all_hooks(root.path());
        let message = tools.take_config_diagnostics().pop().unwrap().to_string();
        let event = astra_services::runs::transform_run_event_for_client(serde_json::json!({
            "type": "warning", "code": "hook_configuration", "message": message,
        }));
        let mut accum = ChatTurnSseAccum::default();
        let effects = astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
            &format!("data: {event}\n\n"),
            &mut accum,
            &mut Vec::new(),
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        tx.send(chat_stream::StreamEvent::StatusLine("queued".into()))
            .await
            .unwrap();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "unused",
                executor_id: "unused",
                executor: std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(root.path())),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: Some(tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let delivery = host.on_render_effects(effects);
        tokio::pin!(delivery);
        // A full channel retains this diagnostic instead of sampling it away.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut delivery)
                .await
                .is_err()
        );
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::StatusLine(_))
        ));
        tokio::time::timeout(std::time::Duration::from_secs(1), delivery)
            .await
            .unwrap();
        let warning = rx.recv().await.unwrap();
        assert!(matches!(warning,
            chat_stream::StreamEvent::SystemWarning(text) if text == message && !text.contains("SECRET")));
        assert!(accum.full_text.is_empty());
        assert!(accum.error_message.is_none());
    }

    #[test]
    fn unavailable_approval_explains_denial_without_exposing_credentials() {
        let output = approval_unavailable_tool_output(
            "Git command crosses the allowed boundary. token=ghp_123456789012345678901234567890123456",
        );
        assert!(output.contains("Git command crosses the allowed boundary"));
        assert!(output.contains("Approval is unavailable"));
        assert!(!output.contains("ghp_123456789012345678901234567890123456"));
    }

    #[tokio::test]
    async fn interactive_cancel_reconciles_delayed_http_admission_without_local_tools() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        // A terminal completion racing the user's stop is also settled; do not
        // convert it to a different execution or cancel a newer Session owner.
        for terminal_status in ["cancelled", "completed"] {
            let workspace = tempdir().unwrap();
            let marker = workspace.path().join("must-not-exist");
            let server = MockServer::start().await;
            let accepted = Arc::new(tokio::sync::Notify::new());
            let settled = Arc::new(AtomicBool::new(false));
            let tool = serde_json::json!({
                "type": "tool_request", "request_id": "late-tool", "tool": "write_file",
                "schema_admitted_by_server": true,
                "args": {"path": marker, "content": "must not execute"}
            });
            let wire = format!(
                "data: {{\"type\":\"session_info\",\"session_id\":\"session-late\",\"run_id\":\"run-late\"}}\n\ndata: {tool}\n\ndata: [DONE]\n\n"
            );
            Mock::given(method("GET"))
                .and(path("/delayed-admission"))
                .respond_with({
                    let accepted = accepted.clone();
                    move |_: &wiremock::Request| {
                        accepted.notify_one();
                        ResponseTemplate::new(200)
                            .set_body_string(wire.clone())
                            .set_delay(std::time::Duration::from_millis(30))
                    }
                })
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("DELETE")).and(path("/chat/runs/run-late"))
                .respond_with({
                    let settled = settled.clone();
                    move |_: &wiremock::Request| {
                        settled.store(true, Ordering::SeqCst);
                        ResponseTemplate::new(200).set_body_json(serde_json::json!({
                            "run_id": "run-late", "status": terminal_status, "execution_settled": true
                        }))
                    }
                }).expect(1).mount(&server).await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let incremental =
                Arc::new(astra_turn_core::turn_event_sink::IncrementalTurnState::default());
            let cancel = tokio_util::sync::CancellationToken::new();
            let executor = Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
            let mut permissions = crate::cli::permission_manager::PermissionManager::new(true);
            let mut execution = std::pin::pin!(async {
                let response = api
                    .http_client()
                    .get(format!("{}/delayed-admission", server.uri()))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), reqwest::StatusCode::OK);
                let result = super::consume_turn_sse(
                    super::ChatTurnPrepLineGuard::maybe_start(false, None),
                    response,
                    false,
                    false,
                    80,
                    RenderPolicy::Silent,
                    false,
                    Some(EdgeSseContext {
                        api: &api,
                        token: "synthetic-token",
                        executor_id: "edge-test",
                        executor,
                        render_policy: RenderPolicy::Silent,
                        perm_manager: Some(&mut permissions),
                        cancel_token: Some(&cancel),
                        stream_event_tx: None,
                        stream_event_sink: None,
                        approval_request_tx: None,
                        ask_user_request_tx: None,
                        skill_resolver: None,
                        compensate_non_file_on_failure: false,

                        incremental_state: Some(incremental.clone()),
                        request_session_execution_lease: None,
                    }),
                    0,
                    None,
                    Some(&cancel),
                    None,
                )
                .await;
                assert_eq!(result.core.run_id.as_deref(), Some("run-late"));
                crate::cli::turn::turn_cancellation::fabricate_user_cancel_failure(
                    "cancelled",
                    incremental.clone(),
                )
            });
            tokio::select! {
                biased;
                _ = accepted.notified() => {},
                _ = &mut execution => panic!("the Server must accept before its delayed response arrives"),
            }
            assert!(incremental.snapshot().run_id.is_none());
            cancel.cancel();
            let failure = crate::cli::turn::turn_stream_runner::settle_interactive_user_cancel(
                &mut execution,
                &api,
                "synthetic-token",
                None,
                &incremental,
                crate::cli::turn::turn_stream_runner::InteractiveCancelSource::ProcessInterrupt,
                std::time::Duration::from_secs(3),
            )
            .await
            .unwrap_err();

            assert!(
                settled.load(Ordering::SeqCst),
                "wait for the exact-run acknowledgement"
            );
            assert!(!failure.partial.remote_cancel_required);
            assert_eq!(failure.partial.run_id.as_deref(), Some("run-late"));
            assert!(!marker.exists());
            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests.len(),
                2,
                "only original admission and exact-run cancel; no tools, callbacks, Session lookup or replay"
            );
        }
    }

    #[tokio::test]
    async fn root_context_budget_reaches_the_edge_tool_before_execution() {
        let workspace = tempdir().unwrap();
        let file = workspace.path().join("budget.txt");
        let content = "Tool budget fixture.\n";
        let file_bytes = crate::edge_tools::per_tool_output_limit("") / 2;
        std::fs::write(&file, content.repeat(file_bytes / content.len())).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok":true})))
            .expect(2)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let mut permissions = crate::cli::permission_manager::PermissionManager::new(true);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut permissions),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let context = |run_id, used_tokens| {
            serde_json::json!({
                "type":"context_meta", "run_id":run_id,
                "context_manifest_trace":{"wire":{"budget":{
                    "estimated_input_tokens":used_tokens, "effective_input_limit":100_000,
                }}},
            })
        };
        for (used_tokens, child_tokens, expects_outline) in
            [(95_000, 1_000, true), (1_000, 95_000, false)]
        {
            let tool = serde_json::json!({
                "type":"tool_request", "session_id":"budget-session", "run_id":"budget-run",
                "turn_chain_id":"budget-chain", "request_id":format!("budget-{used_tokens}"),
                "schema_admitted_by_server":true, "execution_timeout_ms":300_000,
                "execution_deadline_unix_ms":4_102_444_800_000_u64,
                "tool":"read_file", "args":{"path":file},
            });
            let wire = format!(
                "data: {{\"type\":\"session_info\",\"session_id\":\"budget-session\",\"run_id\":\"budget-run\"}}\n\ndata: {}\n\ndata: {}\n\ndata: {tool}\n\ndata: [DONE]\n\n",
                context("budget-run", used_tokens),
                context("child-run", child_tokens),
            );
            let mut chunks = futures_util::stream::iter(vec![Ok::<_, String>(wire.into_bytes())]);
            let (result, abort) = super::consume_sse_stream_cancellable(
                &mut chunks,
                &mut host,
                std::time::Duration::from_secs(1),
                None,
                None,
            )
            .await;
            assert!(abort.is_none(), "unexpected abort: {abort:?}");
            let [result] = result.tool_results.as_slice() else {
                panic!("expected one Edge result")
            };
            assert_eq!(result.status, "completed", "{}", result.output);
            assert_eq!(result.output.starts_with("File is large"), expects_outline);
        }
    }

    #[tokio::test]
    async fn server_read_only_tool_request_binds_an_immutable_local_ceiling() {
        let temp = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .expect(2)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let mut permissions = crate::cli::permission_manager::PermissionManager::new(true);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut permissions),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        // Both requests and DONE share a network chunk. The second exchange
        // proves ordinary permission still works, rather than all writes being
        // denied by a broken fixture or a leaked host-wide ceiling.
        for read_only in [true, false] {
            let marker = temp.path().join(format!("marker-{read_only}"));
            let event = serde_json::json!({
                "type": "tool_request", "session_id": "readonly-session",
                "run_id": "readonly-run", "turn_chain_id": "readonly-chain",
                "request_id": format!("readonly-write-{read_only}"),
                "schema_admitted_by_server": true, "read_only_execution": read_only,
                "execution_timeout_ms": 300000, "command_timeout_cap_ms": 30_000, "execution_deadline_unix_ms": 4102444800000u64,
                "tool": "write_file", "args": {"path": marker, "content": "published"}
            });
            let wire = format!(
                "data: {{\"type\":\"session_info\",\"session_id\":\"readonly-session\",\"run_id\":\"readonly-run\"}}\n\ndata: {event}\n\ndata: [DONE]\n\n"
            );
            let mut chunks = futures_util::stream::iter(vec![Ok::<_, String>(wire.into_bytes())]);
            let (result, abort) = super::consume_sse_stream_cancellable(
                &mut chunks,
                &mut host,
                std::time::Duration::from_secs(1),
                None,
                None,
            )
            .await;
            assert!(abort.is_none(), "unexpected abort: {abort:?}");
            assert_eq!(result.tool_results.len(), 1);
            assert_eq!(marker.exists(), !read_only);
            assert_eq!(
                result.tool_results[0].status,
                if read_only { "rejected" } else { "completed" }
            );
        }

        let malformed = serde_json::json!({
            "type": "tool_request",
            "request_id": "bad-authority",
            "read_only_execution": "true"
        });
        assert!(host.on_accepted_sse_event(&malformed).await.is_err());
    }

    #[tokio::test]
    async fn missing_approval_sink_fails_closed_with_reason_in_both_render_modes() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let workspace = tempdir().expect("workspace");
        let args =
            serde_json::json!({"command": format!("git -C {} status", workspace.path().display())});

        for render_policy in [RenderPolicy::Silent, RenderPolicy::Stream] {
            let executor =
                std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
            let mut pm = crate::cli::permission_manager::PermissionManager::with_project(
                false,
                workspace.path(),
            );
            let mut host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &api,
                    token: "tok",
                    executor_id: "edge-test",
                    executor,
                    render_policy,
                    perm_manager: Some(&mut pm),
                    cancel_token: None,
                    stream_event_tx: None,
                    stream_event_sink: None,
                    approval_request_tx: None,
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,

                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );
            host.tool_result_identities.insert(
                "denied-git".to_string(),
                ToolResultIdentity {
                    work_attribution: None,
                    session_id: "test-session".to_string(),
                    run_id: "test-run".to_string(),
                    turn_chain_id: "test-chain".to_string(),
                    request_id: "denied-git".to_string(),
                    execution_deadline_unix_ms: u64::MAX,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_secs(300),
                },
            );
            let result = host
                .execute_tool(&parallel_batch_request(
                    "direct",
                    "denied-git",
                    "bash",
                    (args).clone(),
                ))
                .await;
            assert_eq!(result.status, "rejected", "{}", result.output);
            assert!(
                result.output.contains("Approval is unavailable"),
                "{}",
                result.output
            );
            assert!(
                result.output.contains("Operation not executed"),
                "{}",
                result.output
            );
            assert_eq!(
                result
                    .tool_result_fields
                    .as_ref()
                    .and_then(|fields| fields.get("execution_started")),
                Some(&Value::Bool(false))
            );
            assert_eq!(
                result
                    .tool_result_fields
                    .as_ref()
                    .and_then(|fields| fields.get("disposition")),
                Some(&Value::String("rejected".to_string()))
            );
            let fields = result.tool_result_fields.as_ref().unwrap();
            assert_eq!(
                ToolCallDisposition::from_execution_metadata(
                    fields.get("disposition"),
                    fields.get("execution_started").and_then(Value::as_bool),
                    astra_tools::execution_outcome::outcome_is_unknown(Some(fields)),
                    ToolCallDisposition::Executed,
                ),
                ToolCallDisposition::Rejected
            );
            let requests = server.received_requests().await.expect("requests");
            let callback: Value = serde_json::from_slice(&requests.last().unwrap().body).unwrap();
            assert_eq!(callback["tool_result_fields"]["execution_started"], false);
            assert_eq!(callback["tool_result_fields"]["disposition"], "rejected");
        }
    }

    #[test]
    fn hard_stream_failure_retains_precedence_over_concurrent_stdout_closure() {
        use crate::cli::stream::streaming_types::OutputTransportFailure;

        assert_eq!(
            terminal_output_failure_for_event(true, Some(OutputTransportFailure::Closed)),
            None
        );
        assert_eq!(
            terminal_output_failure_for_event(false, Some(OutputTransportFailure::Closed)),
            Some(OutputTransportFailure::Closed)
        );
    }

    fn structured_work_output(payload_bytes: usize) -> String {
        serde_json::json!({
            "status": "completed",
            "result": "x".repeat(payload_bytes),
            "work_unit_observation": {
                "id": "work-1",
                "kind": "future_async_capability",
                "status": "completed",
                "revision": 2,
                "mode": "transition",
                "wake_policy": "none"
            }
        })
        .to_string()
    }

    #[test]
    fn request_token_lanes_come_from_one_physical_sse_exchange() {
        let usage = request_token_usage_from_accum(&ChatTurnSseAccum {
            current_request_usage: Some(astra_turn_types::RequestTokenUsage {
                fresh_input_tokens: 200,
                cache_read_tokens: 800,
                cache_creation_tokens: 100,
                output_tokens: 50,
            }),
            prompt_tokens: 200,
            cache_read_tokens: 800,
            cache_creation_tokens: 100,
            completion_tokens: 50,
            has_usage: true,
            ..Default::default()
        });
        assert_eq!(
            usage,
            Some(astra_turn_types::RequestTokenUsage {
                fresh_input_tokens: 200,
                cache_read_tokens: 800,
                cache_creation_tokens: 100,
                output_tokens: 50,
            })
        );
        assert_eq!(
            request_token_usage_from_accum(&ChatTurnSseAccum::default()),
            None,
            "missing provider usage must stay unknown rather than becoming a zero request"
        );
    }

    #[test]
    fn context_window_policy_comes_only_from_server_manifest() {
        let policy = server_context_window_policy_from_accum(&ChatTurnSseAccum {
            context_manifest_trace: Some(serde_json::json!({
                "context_window_policy": {
                    "raw_context_window_tokens": 1_000_000,
                    "usable_input_limit_tokens": 800_000
                }
            })),
            ..Default::default()
        });

        assert_eq!(policy, Some((1_000_000, 800_000)));
    }

    #[test]
    fn malformed_server_context_window_policy_stays_unknown() {
        for trace in [
            serde_json::json!({}),
            serde_json::json!({
                "context_window_policy": {
                    "raw_context_window_tokens": 1_000_000
                }
            }),
            serde_json::json!({
                "context_window_policy": {
                    "raw_context_window_tokens": 100,
                    "usable_input_limit_tokens": 101
                }
            }),
            serde_json::json!({
                "context_window_policy": {
                    "raw_context_window_tokens": 0,
                    "usable_input_limit_tokens": 0
                }
            }),
        ] {
            assert_eq!(
                server_context_window_policy_from_accum(&ChatTurnSseAccum {
                    context_manifest_trace: Some(trace),
                    ..Default::default()
                }),
                None
            );
        }
    }

    #[test]
    fn server_context_window_policy_is_forwarded_once_to_observers() {
        let api =
            astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).expect("thin client");
        let workspace = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let (event_tx, mut event_rx) = chat_stream::stream_event_channel();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "token",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: Some(event_tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let accum = ChatTurnSseAccum {
            context_manifest_trace: Some(serde_json::json!({
                "context_window_policy": {
                    "raw_context_window_tokens": 1_000_000,
                    "usable_input_limit_tokens": 800_000
                }
            })),
            ..Default::default()
        };

        host.on_accum_update(&accum);
        host.on_accum_update(&ChatTurnSseAccum {
            context_manifest_trace: Some(serde_json::json!({
                "context_window_policy": {
                    "raw_context_window_tokens": 100,
                    "usable_input_limit_tokens": 101
                }
            })),
            ..Default::default()
        });
        host.on_accum_update(&accum);

        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowPolicy {
                raw_window_tokens: 1_000_000,
                usable_input_tokens: 800_000,
            })
        ));
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowMeasured(None))
        ));
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::RequestTokenUsage(None))
        ));
        assert!(
            event_rx.try_recv().is_err(),
            "unknown metadata and replay must not duplicate the last confirmed server policy"
        );

        host.on_accum_update(&ChatTurnSseAccum {
            current_request_usage: Some(astra_turn_types::RequestTokenUsage::default()),
            ..accum.clone()
        });
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowMeasured(Some(0)))
        ));
        assert!(
            matches!(event_rx.try_recv(), Ok(chat_stream::StreamEvent::RequestTokenUsage(Some(usage))) if usage == astra_turn_types::RequestTokenUsage::default())
        );
        host.on_accum_update(&accum);
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowMeasured(None))
        ));
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::RequestTokenUsage(None))
        ));
        assert!(event_rx.try_recv().is_err());
    }

    #[test]
    fn partial_input_measurement_reaches_context_observers_without_billing_lanes() {
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let workspace = tempdir().unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let (event_tx, mut event_rx) = chat_stream::stream_event_channel();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "token",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: Some(event_tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let mut accum = ChatTurnSseAccum {
            current_request_input_tokens: Some(100_000),
            ..Default::default()
        };
        host.on_accum_update(&accum);
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowMeasured(Some(
                100_000
            )))
        ));
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::RequestTokenUsage(None))
        ));

        accum.current_request_input_tokens = Some(120_000);
        host.on_accum_update(&accum);
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowMeasured(Some(
                120_000
            )))
        ));
        assert!(event_rx.try_recv().is_err());

        accum.current_request_usage = Some(astra_turn_types::RequestTokenUsage {
            fresh_input_tokens: 20_000,
            cache_read_tokens: 100_000,
            cache_creation_tokens: 0,
            output_tokens: 1_000,
        });
        host.on_accum_update(&accum);
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::RequestTokenUsage(Some(_)))
        ));
        assert!(event_rx.try_recv().is_err());

        accum.current_request_input_tokens = Some(130_000);
        host.on_accum_update(&accum);
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowMeasured(None))
        ));
        accum.current_request_input_tokens = Some(120_000);
        host.on_accum_update(&accum);
        assert!(matches!(
            event_rx.try_recv(),
            Ok(chat_stream::StreamEvent::ContextWindowMeasured(Some(
                120_000
            )))
        ));
        assert!(event_rx.try_recv().is_err());
    }

    #[test]
    fn request_token_lanes_ignore_server_run_totals_without_context_evidence() {
        let usage = request_token_usage_from_accum(&ChatTurnSseAccum {
            prompt_tokens: 2_127_556,
            cache_read_tokens: 1_706_112,
            completion_tokens: 34_000,
            has_usage: true,
            current_request_usage: None,
            ..Default::default()
        });
        assert_eq!(
            usage, None,
            "aggregate counts cannot certify one physical request"
        );

        let aggregate = ChatTurnSseAccum {
            usage_is_run_total: true,
            ..ChatTurnSseAccum {
                prompt_tokens: 2_127_556,
                cache_read_tokens: 1_706_112,
                completion_tokens: 34_000,
                has_usage: true,
                ..Default::default()
            }
        };
        assert_eq!(
            request_token_usage_from_accum(&aggregate),
            None,
            "server run totals need explicit last-request evidence before driving context UI"
        );
    }

    #[test]
    fn structured_work_output_stays_parseable_without_tool_name_special_cases() {
        let output = structured_work_output(6_000);
        let event = tool_output_event_text("future_tool_unknown_to_cli", &output);

        assert_eq!(event, output);
        let parsed: Value = serde_json::from_str(&event).expect("event must remain valid JSON");
        assert_eq!(parsed["work_unit_observation"]["status"], "completed");
    }

    #[test]
    fn server_work_board_event_extracts_only_the_versioned_event_envelope() {
        let event = serde_json::json!({
            "type": astra_server_types::WORK_TASK_BOARD_UPDATE_EVENT_TYPE,
            "task_board_update": {"schema_version": 1, "work_id": "work-1"}
        });
        assert_eq!(
            work_task_board_update_from_server_event(&event),
            Some(serde_json::json!({"schema_version": 1, "work_id": "work-1"}))
        );
        assert!(
            work_task_board_update_from_server_event(&serde_json::json!({
                "type": "tool_call_end",
                "task_board_update": {"schema_version": 1}
            }))
            .is_none()
        );
        assert!(
            work_task_board_update_from_server_event(&serde_json::json!({
                "type": astra_server_types::WORK_TASK_BOARD_UPDATE_EVENT_TYPE
            }))
            .is_none()
        );
    }

    #[test]
    fn server_tool_events_have_one_display_projection_and_edge_events_are_ignored() {
        let server_start = serde_json::json!({
            "type": "tool_call",
            "tool_call": {
                "id": "call-introspect",
                "function": {
                    "name": "introspect",
                    "arguments": "{\"scope\":\"current_turn\"}"
                }
            }
        });
        let (id, name, args) = server_tool_start_fields(&server_start).expect("server tool start");
        assert_eq!(id.as_deref(), Some("call-introspect"));
        assert_eq!(name, "introspect");
        assert_eq!(args["scope"], "current_turn");
        assert!(!server_tool_event_is_client_owned(&server_start));

        let edge_start = serde_json::json!({
            "type": "tool_call",
            "transport": "edge_ws",
            "tool_call": {
                "id": "call-edge",
                "function": {"name": "read_file", "arguments": "{}"}
            }
        });
        assert!(server_tool_event_is_client_owned(&edge_start));
        assert!(server_tool_start_fields(&edge_start).is_some());

        let completed = serde_json::json!({
            "type": "tool_call_end",
            "call_id": "call-introspect",
            "status": "ok",
            "duration_ms": 17,
            "result": {"snapshot": {"turn": 3}}
        });
        assert_eq!(
            server_tool_completion_id(&completed).as_deref(),
            Some("call-introspect")
        );
        assert_eq!(server_tool_completion_status(&completed), "completed");
        assert_eq!(
            server_tool_completion_output(&completed),
            r#"{"snapshot":{"turn":3}}"#
        );

        let failed = serde_json::json!({
            "type": "tool_transport_failed",
            "call_id": "call-introspect",
            "success": false,
            "error": "permission denied"
        });
        assert_eq!(server_tool_completion_status(&failed), "failed");
        assert_eq!(server_tool_completion_output(&failed), "permission denied");
    }

    #[test]
    fn non_tool_event_metadata_does_not_enter_tool_provenance_validation() {
        let workspace_bound = serde_json::json!({
            "type": "workspace_bound",
            "transport": "future_transport",
            "executor": {"kind": "future_executor"}
        });
        assert!(!server_tool_event_requires_provenance(&workspace_bound));
        assert_eq!(server_tool_event_owner(&workspace_bound), Ok(None));
        assert!(!server_tool_event_is_client_owned(&workspace_bound));

        let routing = serde_json::json!({
            "type": "tool_routing_decision",
            "transport": "future_transport"
        });
        assert!(server_tool_event_requires_provenance(&routing));
        assert!(server_tool_event_owner(&routing).is_err());
    }

    #[tokio::test]
    async fn server_tool_lifecycle_emits_once_and_edge_route_emits_nothing() {
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(server.uri().as_str(), None).expect("client");
        let workspace = tempdir().expect("workspace");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let ctx = EdgeSseContext {
            api: &api,
            token: "test-token",
            executor_id: "edge-test",
            executor,
            render_policy: RenderPolicy::Silent,
            perm_manager: None,
            cancel_token: None,
            stream_event_tx: Some(tx),
            stream_event_sink: None,
            approval_request_tx: None,
            ask_user_request_tx: None,
            skill_resolver: None,
            compensate_non_file_on_failure: false,

            incremental_state: None,
            request_session_execution_lease: None,
        };
        let mut host = CliSseStreamHost::from_edge_ctx(ctx, 80, false);

        for (call_id, executed, expected_evidence) in [
            ("pre-dispatch-rejected", false, true),
            ("executed-rejected", true, false),
        ] {
            host.on_accepted_sse_event(&serde_json::json!({
                "type": "tool_call_end",
                "call_id": call_id,
                "tool": "introspect",
                "arguments": {},
                "status": "rejected",
                "disposition": "rejected",
                "executed": executed,
                "terminal_event_type": "tool_call_rejected",
                "output": "Invalid arguments before dispatch",
                "transport": "server_local",
                "executor": {"kind": "server_local"}
            }))
            .await
            .expect("server terminal accepted without a prior execution start");
            let Some(chat_stream::StreamEvent::ToolCompleted {
                tool_use_id,
                server_terminal,
                ..
            }) = rx.recv().await
            else {
                panic!("expected one tool terminal");
            };
            assert_eq!(tool_use_id, call_id);
            assert_eq!(server_terminal.is_some(), expected_evidence);
        }

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "tool_call": {
                "id": "server-call",
                "function": {"name": "introspect", "arguments": "{}"}
            }
        }))
        .await
        .expect("model request accepted");
        assert!(
            rx.try_recv().is_err(),
            "unrouted model request is not execution evidence"
        );

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "call_id": "server-call",
            "tool": "introspect",
            "arguments": {"scope": "current_turn"},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("server execution start accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolStarted { ref name, .. }) if name == "introspect"
        ));

        // A later route/lifecycle projection may carry only identity. It may
        // enrich the existing start, but must never erase the admitted args
        // that drive the final user-facing description.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_start",
            "call_id": "server-call",
            "tool": "introspect",
            "arguments": {},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("partial replayed start accepted");
        assert!(rx.try_recv().is_err(), "partial replay must not repaint");
        assert_eq!(
            host.observer.server_tool_calls["server-call"].args["scope"], "current_turn",
            "partial replay must preserve the admitted arguments"
        );
        let active_owner_conflict = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_call_start",
                "call_id": "server-call",
                "tool": "introspect",
                "arguments": {"scope": "current_turn"},
                "transport": "edge_ws",
                "executor": {"kind": "edge_agent"}
            }))
            .await
            .expect_err("a live server call cannot be reclaimed by an edge owner");
        assert!(active_owner_conflict.contains("changed execution owner"));
        assert!(
            host.observer.server_tool_calls.contains_key("server-call"),
            "owner conflict must not erase the unresolved server call"
        );
        let active_conflict_error = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_call_start",
                "call_id": "server-call",
                "tool": "reflect",
                "arguments": {"scope": "current_run"},
                "transport": "server_local",
                "executor": {"kind": "server_local"}
            }))
            .await
            .expect_err("conflicting active start must fail the stream contract");
        assert!(active_conflict_error.contains("conflicting active start payload"));

        // Nested agent events share the same transport. Cardinality is not
        // identity: an incomplete child event must never close the only live
        // parent tool cell.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "tool": "web_fetch",
            "status": "failed",
            "duration_ms": 1_700,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("identityless nested completion remains observational");
        assert!(
            rx.try_recv().is_err(),
            "identityless child completion must not repaint the parent"
        );
        assert!(
            host.observer.server_tool_calls.contains_key("server-call"),
            "the exact parent call must remain live until its own terminal event"
        );

        // A runtime route reports transport completion before the canonical
        // receipt.  The transport event carries no result and must remain
        // observational; it cannot claim the TUI terminal or fingerprint.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_transport_completed",
            "call_id": "server-call",
            "success": true,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("transport completion is observational");
        assert!(host.observer.server_tool_calls.contains_key("server-call"));

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "server-call",
            "tool": "introspect",
            "success": true,
            "output": "snapshot",
            "duration_ms": 3,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("server execution completion accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolCompleted { ref name, .. }) if name == "introspect"
        ));

        let completed_owner_conflict = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_call_end",
                "call_id": "server-call",
                "tool": "introspect",
                "success": true,
                "result": "snapshot",
                "transport": "edge_ws",
                "executor": {"kind": "edge_agent"}
            }))
            .await
            .expect_err("a completed server call cannot be replayed by an edge owner");
        assert!(completed_owner_conflict.contains("changed execution owner"));
        assert!(
            host.observer
                .server_tool_completed_ids
                .contains("server-call"),
            "owner conflict must not erase the canonical completed terminal"
        );

        let provenance_conflict = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_transport_completed",
                "call_id": "route-conflict",
                "success": true,
                "transport": "edge_ws",
                "executor": {"kind": "server_local"}
            }))
            .await
            .expect_err("contradictory route provenance must fail closed");
        assert!(provenance_conflict.contains("contradictory"));
        let unknown_provenance = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_transport_started",
                "call_id": "unknown-route",
                "tool": "introspect",
                "transport": "future_transport",
            }))
            .await
            .expect_err("unknown transport provenance must fail closed");
        assert!(unknown_provenance.contains("unknown execution transport"));

        // The server may project both transport completion and tool_call_end;
        // only one terminal UI event is allowed for one call id.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "server-call",
            "tool": "introspect",
            "success": true,
            "result": "snapshot",
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("duplicate terminal accepted");
        assert!(
            rx.try_recv().is_err(),
            "duplicate terminal must not repaint"
        );
        let terminal_conflict_error = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_call_end",
                "call_id": "server-call",
                "tool": "introspect",
                "status": "failed",
                "error": "late failure from a second terminal owner",
                "transport": "server_local",
                "executor": {"kind": "server_local"}
            }))
            .await
            .expect_err("conflicting terminal outcome must fail the stream contract");
        assert!(terminal_conflict_error.contains("conflicting terminal outcome"));

        // Reordered/replayed delivery can repeat the start after its terminal.
        // The completed id is monotonic: the replay is ignored and must not
        // make the exchange fail the unresolved-call guard at [DONE].
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_start",
            "call_id": "server-call",
            "tool": "introspect",
            "arguments": {"scope": "current_turn"},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("replayed completed start is idempotent");
        assert!(!host.observer.server_tool_calls.contains_key("server-call"));
        assert!(rx.try_recv().is_err(), "replayed start must not repaint");
        let conflict_error = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_call_start",
                "call_id": "server-call",
                "tool": "reflect",
                "arguments": {},
                "transport": "server_local",
                "executor": {"kind": "server_local"}
            }))
            .await
            .expect_err("a conflicting replayed start must fail closed");
        assert!(conflict_error.contains("conflicting start payload"));

        // A live progress gap may drop the start while the server's terminal
        // convergence replay still arrives at settlement. The terminal event
        // is self-contained and must close a usable card on its own.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "server-terminal-only",
            "tool": "reflect",
            "arguments": {"scope": "current_run"},
            "status": "completed",
            "success": true,
            "result": "reflection",
            "duration_ms": 4,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("terminal convergence event accepted without its lossy start");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolCompleted {
                ref name,
                ref status,
                ref output,
                ..
            }) if name == "reflect"
                && status == "completed"
                && output.as_deref().is_some_and(|value| value.contains("reflection"))
        ));

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "call_id": "fanout-call",
            "tool": "agent_fanout",
            "arguments": {"action": "start", "target_count": 2, "slots": []},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("fanout execution start accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolStarted { ref name, .. })
                if name == "agent_fanout"
        ));

        // Admission may have already created the children while a lossy
        // transport projection carries no launch receipt. It is not a
        // terminal lifecycle fact and must leave the original cell open for
        // host/registry reconciliation.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "fanout-call",
            "tool": "agent_fanout",
            "status": "failed",
            "duration_ms": 1_100,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("receipt-less fanout completion remains observational");
        assert!(
            rx.try_recv().is_err(),
            "receipt-less fanout completion must not paint a false failure"
        );
        assert!(host.observer.server_tool_calls.contains_key("fanout-call"));
        assert!(
            !host
                .observer
                .server_tool_completed_ids
                .contains("fanout-call")
        );

        // Real launch metadata can exceed the terminal event budget. Exercise
        // the shared projector, not a hand-written compact completion, so the
        // launch closes before [DONE] without weakening receipt validation.
        let launch = serde_json::json!({
            "status":"started", "group_id":"fanout-group", "target_count":3,
            "instruction":"launch guidance ".repeat(400),
            "work_unit_observation": {
                "id":"fanout-group", "kind":"agent_fanout", "status":"running",
                "revision":4, "mode":"current", "wake_policy":"on_attention_or_terminal"
            }
        });
        let projected = astra_services::runs::project_tool_terminal_presentation(
            serde_json::json!({
                "type": "tool_call_end",
                "call_id": "fanout-call",
                "tool": "agent_fanout",
                "status": "running",
                "output": null,
                "result": launch.to_string(),
                "duration_ms": 1_250,
                "transport": "server_local",
                "executor": {"kind": "server_local"}
            }),
            3968,
        );
        assert!(projected.to_string().len() <= 3968);
        assert_eq!(projected["result"]["group_id"], "fanout-group");
        host.on_accepted_sse_event(&projected)
            .await
            .expect("typed fanout receipt accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolCompleted {
                ref name,
                ref status,
                ref output,
                ..
            }) if name == "agent_fanout"
                && status == "completed"
                && output.as_deref().is_some_and(|value| value.contains("fanout-group"))
        ));
        assert!(!host.observer.server_tool_calls.contains_key("fanout-call"));
        assert!(
            host.observer
                .server_tool_completed_ids
                .contains("fanout-call")
        );

        let mut conflicting_replay = projected.clone();
        conflicting_replay["executed"] = serde_json::json!(false);
        let replay_execution_conflict = host
            .on_accepted_sse_event(&conflicting_replay)
            .await
            .expect_err("a replayed terminal with a different execution fact must fail closed");
        assert!(replay_execution_conflict.contains("conflicting terminal outcome"));
        assert!(
            host.observer
                .server_tool_completed_ids
                .contains("fanout-call")
        );

        // A server admission rejection is a terminal for this exact call,
        // even though it has no fanout group receipt. The typed envelope fact
        // proves that no child could have been created; a plain error string
        // alone would remain provisional and wait for registry reconciliation.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "call_id": "fanout-rejected-call",
            "tool": "agent_fanout",
            "arguments": {"action": "start"},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("fanout rejection start accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolStarted { ref name, .. })
                if name == "agent_fanout"
        ));
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "fanout-rejected-call",
            "tool": "agent_fanout",
            "status": "rejected",
            "executed": false,
            "error_kind": "deferred_tool_descriptor_stale",
            "output": "The selected deferred tool descriptor is stale; select it again.",
            "duration_ms": 0,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("typed pre-admission rejection accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolCompleted {
                ref name,
                ref status,
                ..
            }) if name == "agent_fanout" && status == "rejected"
        ));
        assert!(
            !host
                .observer
                .server_tool_calls
                .contains_key("fanout-rejected-call")
        );
        assert!(
            host.observer
                .server_tool_completed_ids
                .contains("fanout-rejected-call")
        );

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "call_id": "fanout-stop-call",
            "tool": "agent_fanout",
            "arguments": {"action": "stop_group", "group_id": "fanout-group"},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("fanout stop start accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolStarted { ref name, .. })
                if name == "agent_fanout"
        ));
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "fanout-stop-call",
            "tool": "agent_fanout",
            "status": "completed",
            "result": {"status": "cancelled", "group_id": "fanout-group"},
            "duration_ms": 2,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("fanout stop completion accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolCompleted { ref status, .. })
                if status == "completed"
        ));

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "tool_call": {
                "id": "edge-call",
                "function": {"name": "read_file", "arguments": "{}"}
            }
        }))
        .await
        .expect("edge model request accepted");
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "call_id": "edge-call",
            "tool": "read_file",
            "arguments": {},
            "transport": "edge_ws",
            "executor": {"kind": "edge_agent"}
        }))
        .await
        .expect("edge execution start accepted");
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "edge-call",
            "tool": "read_file",
            "success": true,
            "output": "content",
            "duration_ms": 1,
            "transport": "edge_ws",
            "executor": {"kind": "edge_agent"}
        }))
        .await
        .expect("edge execution completion accepted");
        assert!(
            rx.try_recv().is_err(),
            "edge execution is rendered by its local executor"
        );

        // A client transport start is execution evidence, even when no
        // terminal has arrived yet. Once it claims the call id, a later
        // server route must fail closed instead of letting the TUI silently
        // switch owners mid-flight.
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_transport_started",
            "call_id": "edge-start-only",
            "tool": "read_file",
            "arguments": {},
            "transport": "edge_ws",
            "executor": {"kind": "edge_agent"}
        }))
        .await
        .expect("edge transport start accepted");
        let edge_start_owner_conflict = host
            .on_accepted_sse_event(&serde_json::json!({
                "type": "tool_transport_started",
                "call_id": "edge-start-only",
                "tool": "read_file",
                "arguments": {},
                "transport": "server_local",
                "executor": {"kind": "server_local"}
            }))
            .await
            .expect_err("a client execution start cannot be reclaimed by Server");
        assert!(edge_start_owner_conflict.contains("changed execution owner"));

        // A complete physical exchange is accepted and its correlation state
        // is then reset.  A later exchange with a missing terminal is rejected
        // instead of being silently treated as successful `[DONE]`.
        host.on_sse_done(&ChatTurnSseAccum {
            stream_complete: true,
            ..Default::default()
        })
        .await
        .expect("closed server-owned exchange is valid");

        // The provider-facing request may carry an edge-global binding even
        // when route selection later moves the same call to a server
        // executor.  The production route boundary announces that decision
        // with `tool_routing_decision` followed by the typed
        // `tool_transport_started`; the latter is the authoritative start
        // for TUI correlation.  A missing canonical terminal must remain an
        // unresolved lifecycle, rather than passing [DONE].
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call",
            "call_id": "edge-to-server-call",
            "tool": "introspect",
            "arguments": {"scope": "current_turn"},
            "transport": "edge_ws",
            "executor": {"kind": "edge_agent"}
        }))
        .await
        .expect("edge-bound provider request accepted");
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_routing_decision",
            "call_id": "edge-to-server-call",
            "tool": "introspect",
            "route": "server_runtime",
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("server route decision accepted");
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_transport_started",
            "call_id": "edge-to-server-call",
            "tool": "introspect",
            "arguments": {"scope": "current_turn"},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("server transport start accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolStarted { ref name, .. })
                if name == "introspect"
        ));
        let transport_start_done_error = host
            .on_sse_done(&ChatTurnSseAccum {
                stream_complete: true,
                ..Default::default()
            })
            .await
            .expect_err("transport start without canonical end must fail DONE");
        assert!(transport_start_done_error.contains("edge-to-server-call"));
        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_end",
            "call_id": "edge-to-server-call",
            "tool": "introspect",
            "success": true,
            "output": "snapshot",
            "duration_ms": 2,
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("server canonical end accepted");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ToolCompleted { ref name, .. })
                if name == "introspect"
        ));
        host.on_sse_done(&ChatTurnSseAccum {
            stream_complete: true,
            ..Default::default()
        })
        .await
        .expect("server canonical end closes the lifecycle");

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "tool_call_start",
            "call_id": "unresolved-call",
            "tool": "introspect",
            "arguments": {},
            "transport": "server_local",
            "executor": {"kind": "server_local"}
        }))
        .await
        .expect("unresolved start is observed before DONE");
        let done_error = host
            .on_sse_done(&ChatTurnSseAccum {
                stream_complete: true,
                ..Default::default()
            })
            .await
            .expect_err("DONE must reject an unresolved server call");
        assert!(done_error.contains("unresolved-call"));
    }

    #[test]
    fn explain_analyze_wire_event_requires_a_closed_valid_schema() {
        let valid = serde_json::json!({
            "type": "explain_analyze",
            "schema_version": 1,
            "event_id": "clock-1:1",
            "run_id": "run-1",
            "turn_id": "turn-1",
            "node_id": "turn-1",
            "producer_id": "server-loop",
            "clock_domain_id": "clock-1",
            "kind": "turn",
            "label": "User turn",
            "transition": "started",
            "elapsed_ms": 0,
        });
        let fact = super::explain_analyze_event_from_server_event(&valid).expect("typed fact");
        assert_eq!(fact.event_id, "clock-1:1");
        assert!(fact.is_valid());

        let mut extended = valid.clone();
        extended["internal_reasoning"] = serde_json::json!("not a protocol fact");
        assert!(
            super::explain_analyze_event_from_server_event(&extended)
                .expect_err("closed schema rejects extension")
                .contains("does not match")
        );

        let mut invalid = valid;
        invalid["schema_version"] = serde_json::json!(99);
        assert!(
            super::explain_analyze_event_from_server_event(&invalid)
                .expect_err("unsupported version is rejected")
                .contains("validation")
        );
    }

    #[tokio::test]
    async fn accepted_explain_analyze_fact_reaches_the_typed_stream_channel() {
        let cancel = tokio_util::sync::CancellationToken::new();
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(server.uri().as_str(), None).expect("client");
        let workspace = tempdir().expect("workspace");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let fill_tx = tx.clone();
        let ctx = EdgeSseContext {
            api: &api,
            token: "test-token",
            executor_id: "edge-test",
            executor,
            render_policy: RenderPolicy::Silent,
            perm_manager: None,
            cancel_token: Some(&cancel),
            stream_event_tx: Some(tx),
            stream_event_sink: None,
            approval_request_tx: None,
            ask_user_request_tx: None,
            skill_resolver: None,
            compensate_non_file_on_failure: false,

            incremental_state: None,
            request_session_execution_lease: None,
        };
        let mut host = CliSseStreamHost::from_edge_ctx(ctx, 80, false);
        host.observer.explain_analyze_enabled = true;
        let event = serde_json::json!({
            "type": "explain_analyze",
            "schema_version": 1,
            "event_id": "clock-1:1",
            "run_id": "run-1",
            "turn_id": "turn-1",
            "node_id": "turn-1",
            "producer_id": "server-loop",
            "clock_domain_id": "clock-1",
            "kind": "turn",
            "label": "User turn",
            "transition": "started",
            "elapsed_ms": 0,
        });

        host.on_accepted_sse_event(&event)
            .await
            .expect("valid Explain Analyze event is accepted");

        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ExplainAnalyze(fact))
                if fact.event_id == "clock-1:1" && fact.is_valid()
        ));

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "stream_gap",
            "explain_analyze_recovered": false,
        }))
        .await
        .expect("delivery gap remains observable");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ExplainAnalyzeGap)
        ));

        host.on_accepted_sse_event(&serde_json::json!({
            "type": "stream_gap",
            "explain_analyze_recovered": true,
        }))
        .await
        .expect("recovered Explain Analyze gap is complete");
        assert!(rx.try_recv().is_err());

        // Explain observations are best effort for the interactive TUI.  A
        // full renderer channel must not hold the SSE reader hostage and
        // make the next short user turn appear to hang.
        for _ in 0..8 {
            fill_tx
                .try_send(chat_stream::StreamEvent::Token {
                    model_item_id: None,
                    text: "queued".into(),
                })
                .expect("test queue accepts the saturation fixture");
        }
        let mut congested = event.clone();
        congested["event_id"] = serde_json::json!("clock-1:2");
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            host.on_accepted_sse_event(&congested),
        )
        .await
        .expect("full TUI observation queue must not block")
        .expect("valid Explain Analyze event is accepted");
        assert!(
            host.observer.explain_analyze_observer_gap,
            "a dropped typed fact must retain an integrity marker outside the lossy queue"
        );
        // Lifecycle facts must survive the same congestion that may sample
        // Explain observations. Drain only after polling the terminal send.
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveTermination,
        };
        let terminal = AgentLiveEvent {
            run_id: "child-run".into(),
            agent_id: "child".into(),
            kind: AgentLiveEventKind::AgentTerminated {
                termination: AgentLiveTermination::Completed,
                duration_ms: 10,
                reason: None,
            },
        };
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            tokio::join!(host.on_agent_live_event(terminal), async {
                for _ in 0..8 {
                    assert!(matches!(
                        rx.recv().await,
                        Some(chat_stream::StreamEvent::Token { text, .. }) if text == "queued"
                    ));
                }
                assert!(
                    matches!(rx.recv().await, Some(chat_stream::StreamEvent::AgentLive(event))
                    if matches!(event.kind, AgentLiveEventKind::AgentTerminated { .. }))
                );
            });
        })
        .await
        .expect("child terminal survives the full renderer channel");

        host.last_bound_run_id = Some("run-1".into());
        for _ in 0..8 {
            fill_tx
                .try_send(chat_stream::StreamEvent::Token {
                    model_item_id: None,
                    text: "queued".into(),
                })
                .expect("test queue accepts the publication fixture");
        }
        let publication = astra_turn_types::ArtifactPublicationV1 {
            schema_version: 1,
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            execution_owner_generation: 1,
            artifact_type: "explain_analyze_snapshot".into(),
            recorded: false,
            result: astra_turn_types::ArtifactPublicationResult::Unavailable {
                reason_code: "storage_failed".into(),
                message: "The report could not be saved.".into(),
            },
        };
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            host.on_accepted_sse_event(&publication.to_wire()),
        )
        .await
        .expect("full TUI queue must not block publication forwarding")
        .expect("valid publication event is accepted");
        for _ in 0..8 {
            assert!(matches!(
                rx.recv().await,
                Some(chat_stream::StreamEvent::Token { text, .. }) if text == "queued"
            ));
        }
        host.on_sse_done(&ChatTurnSseAccum::default())
            .await
            .expect("terminal stream completion flushes the publication");
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
                .await
                .expect("reliable publication forwarding timeout"),
            Some(chat_stream::StreamEvent::ExplainAnalyzeSnapshot {
                events,
                delivery_degraded: false,
            }) if events.is_empty()
        ));
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
                .await
                .expect("reliable publication forwarding timeout"),
            Some(chat_stream::StreamEvent::ArtifactPublication(outcome))
                if outcome == publication
        ));

        // The lossy live lane may have dropped one or more typed facts while
        // the renderer was busy. The terminal accumulator still owns the
        // canonical set; `[DONE]` must retain and later deliver that snapshot
        // before settlement instead of allowing the local graph to look
        // complete from a partial live suffix.
        let canonical_fact = super::explain_analyze_event_from_server_event(&event)
            .expect("the fixture is a canonical Explain Analyze fact");
        for _ in 0..8 {
            fill_tx
                .try_send(chat_stream::StreamEvent::Token {
                    model_item_id: None,
                    text: "queued".into(),
                })
                .expect("test queue accepts the snapshot saturation fixture");
        }
        let canonical_accum = ChatTurnSseAccum {
            stream_complete: true,
            explain_analyze_events: vec![canonical_fact.clone()],
            ..Default::default()
        };
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            host.on_sse_done(&canonical_accum),
        )
        .await
        .expect("canonical snapshot emission must not block an unread queue")
        .expect("canonical snapshot closes the exchange");
        assert!(matches!(
            host.observer.pending_explain_analyze_snapshot.as_ref(),
            Some(chat_stream::StreamEvent::ExplainAnalyzeSnapshot {
                events,
                delivery_degraded: false,
            }) if events == &vec![canonical_fact.clone()]
        ));
        for _ in 0..8 {
            assert!(matches!(
                rx.recv().await,
                Some(chat_stream::StreamEvent::Token { text, .. }) if text == "queued"
            ));
        }
        host.on_sse_done(&canonical_accum)
            .await
            .expect("snapshot is flushed once the renderer catches up");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ExplainAnalyzeSnapshot {
                events,
                delivery_degraded: false,
            }) if events == vec![canonical_fact]
        ));

        // A receiver can remain alive while the interactive queue is fully
        // unread. Terminal publication delivery must return promptly with the
        // outcome retained for the outer turn owner, rather than waiting on
        // `send().await` forever.
        for _ in 0..8 {
            fill_tx
                .try_send(chat_stream::StreamEvent::Token {
                    model_item_id: None,
                    text: "queued".into(),
                })
                .expect("test queue accepts the final text fixture");
        }
        host.on_accepted_sse_event(&publication.to_wire())
            .await
            .expect("unavailable publication is accepted while queue is full");
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            host.on_sse_done(&ChatTurnSseAccum {
                stream_complete: true,
                ..Default::default()
            }),
        )
        .await
        .expect("terminal publication must not await an unread queue")
        .expect("SSE done remains valid with retained publication");
        assert!(host.observer.pending_reliable_stream_event.is_some());

        let recovered_publication = astra_turn_types::ArtifactPublicationV1 {
            schema_version: publication.schema_version,
            run_id: publication.run_id.clone(),
            turn_id: publication.turn_id.clone(),
            execution_owner_generation: publication.execution_owner_generation,
            artifact_type: publication.artifact_type.clone(),
            recorded: true,
            result: astra_turn_types::ArtifactPublicationResult::Published {
                handle: format!("artifact://session/explain-analyze/{}", "a".repeat(64)),
            },
        };
        host.on_accepted_sse_event(&recovered_publication.to_wire())
            .await
            .expect("recovered publication is accepted");
        for _ in 0..8 {
            assert!(matches!(
                rx.recv().await,
                Some(chat_stream::StreamEvent::Token { text, .. }) if text == "queued"
            ));
        }
        host.on_sse_done(&ChatTurnSseAccum {
            stream_complete: true,
            ..Default::default()
        })
        .await
        .expect("retained publication flushes once queue drains");
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::ArtifactPublication(outcome))
                if outcome == recovered_publication
        ));

        for _ in 0..8 {
            host.try_emit_stream_event(chat_stream::StreamEvent::Token {
                model_item_id: None,
                text: "queued".into(),
            });
        }
        host.render_policy = RenderPolicy::Stream;
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            host.on_render_effects(vec![SseRenderEffect::StreamText {
                model_item_id: None,
                text: "answer".into(),
            }]),
        )
        .await
        .expect("full TUI queue must not block final text capture");
        while fill_tx
            .try_send(chat_stream::StreamEvent::StatusLine("queued".into()))
            .is_ok()
        {}
        let delivery = host.on_agent_live_gap(astra_turn_core::agent_live_event::AgentLiveGap {
            run_id: "child-run".into(),
            agent_id: "child".into(),
            dropped_event_count: 1,
        });
        tokio::pin!(delivery);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut delivery)
                .await
                .is_err()
        );
        cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(1), delivery)
            .await
            .expect("cancellation releases reliable delivery to an unread UI");
    }

    #[test]
    fn oversized_structured_work_output_preserves_lifecycle_envelope() {
        let output = structured_work_output(70_000);
        let event = tool_output_event_text("future_tool_unknown_to_cli", &output);
        let parsed: Value = serde_json::from_str(&event).expect("event must remain valid JSON");

        assert_eq!(parsed["status"], "completed");
        assert_eq!(parsed["work_unit_observation"]["id"], "work-1");
        assert_eq!(parsed["output_truncated"], true);
        assert_eq!(parsed["output_bytes"], output.len());
        assert!(event.len() < 1_000, "compact envelope was {event}");
    }

    #[test]
    fn oversized_fanout_output_preserves_control_identity_without_deliverables() {
        let output = serde_json::json!({
            "status": "completed",
            "group_id": "review-group",
            "title": "Review",
            "target_count": 2,
            "results": [{
                "slot_index": 0, "agent_id": "a", "run_id": "run-a",
                "result": {"status": "completed", "result": "x".repeat(70_000)}
            }],
            "fanout": {
                "group_id": "review-group",
                "target_count": 2,
                "parent_run_id": "root-run",
                "slots": [
                    {"slot_index": 0, "agent_id": "a", "run_id": "run-a", "status": "completed"},
                    {"slot_index": 1, "agent_id": "b", "run_id": "run-b", "status": "completed"}
                ]
            },
            "work_unit_observation": {
                "id": "review-group",
                "kind": "agent_fanout",
                "status": "completed",
                "revision": 4,
                "mode": "current",
                "wake_policy": "none"
            }
        })
        .to_string();

        let event = tool_output_event_text("agent_fanout", &output);
        let parsed: Value = serde_json::from_str(&event).expect("typed compact receipt");
        assert_eq!(parsed["group_id"], "review-group");
        assert_eq!(parsed["target_count"], 2);
        assert_eq!(parsed["fanout"]["slots"].as_array().map(Vec::len), Some(2));
        assert_eq!(parsed["results"][0]["agent_id"], "a");
        assert_eq!(parsed["results"][0]["run_id"], "run-a");
        assert_eq!(parsed["results"][0]["status"], "completed");
        assert!(parsed["results"][0].get("result").is_none());
        assert!(event.len() < 4_000, "compact envelope was too large");
    }

    #[test]
    fn adversarial_lifecycle_identity_cannot_expand_the_ordered_ui_queue() {
        let huge_id = "g".repeat(100_000);
        let output = serde_json::json!({
            "status": "completed",
            "group_id": huge_id.clone(),
            "results": [{"result": "x".repeat(70_000)}],
            "work_unit_observation": {
                "id": huge_id,
                "kind": "agent_fanout",
                "status": "completed",
                "revision": 1,
                "mode": "current",
                "wake_policy": "none"
            }
        })
        .to_string();

        let event = tool_output_event_text("agent_fanout", &output);
        let parsed: Value = serde_json::from_str(&event).expect("bounded correlation receipt");
        assert_eq!(parsed["lifecycle_observation_omitted"], "oversized");
        assert!(
            parsed["group_id"].is_null(),
            "an ID prefix is not a valid correlation identity"
        );
        assert!(event.len() < 4_000, "ordered event remained oversized");
    }

    #[test]
    fn unusable_local_fanout_result_waits_for_registry_reconciliation() {
        assert!(!tool_completion_is_authoritative(
            "agent_fanout",
            "transport ended without a result"
        ));
        assert!(tool_completion_is_authoritative(
            "agent_fanout",
            r#"{"status":"completed","group_id":"review"}"#
        ));
        assert!(tool_completion_is_authoritative("read_file", ""));
    }

    #[test]
    fn server_fanout_terminal_uses_execution_fact_and_rejects_conflicts() {
        let rejected = serde_json::json!({
            "type": "tool_call_end",
            "status": "rejected",
            "executed": false,
            "output": "deferred descriptor is stale"
        });
        assert_eq!(
            server_tool_completion_is_authoritative(
                &rejected,
                "agent_fanout",
                "deferred descriptor is stale"
            ),
            Ok(true)
        );

        let unknown = serde_json::json!({
            "type": "tool_call_end",
            "status": "unknown",
            "executed": null,
            "output": "execution outcome is unknown"
        });
        assert_eq!(
            server_tool_completion_is_authoritative(
                &unknown,
                "agent_fanout",
                "execution outcome is unknown"
            ),
            Ok(true)
        );

        let conflicting = serde_json::json!({
            "type": "tool_call_end",
            "status": "rejected",
            "executed": true,
            "output": r#"{"status":"rejected","advisory":{"executed":false}}"#
        });
        assert!(
            server_tool_completion_is_authoritative(
                &conflicting,
                "agent_fanout",
                conflicting["output"].as_str().unwrap()
            )
            .is_err()
        );

        let group_conflict = serde_json::json!({
            "type": "tool_call_end",
            "status": "completed",
            "executed": false,
            "output": r#"{"status":"completed","group_id":"group-1"}"#
        });
        assert_eq!(
            server_tool_completion_is_authoritative(
                &group_conflict,
                "agent_fanout",
                group_conflict["output"].as_str().unwrap()
            ),
            Ok(true),
            "an existing group does not prove current-call execution"
        );

        let mut reused = group_conflict.clone();
        reused["disposition"] = serde_json::json!("reused");
        for receipt in [
            r#"{"status":"completed","group_id":"group-1"}"#,
            r#"{"status":"completed","group_id":"group-1","executed":true}"#,
        ] {
            assert_eq!(
                server_tool_completion_is_authoritative(&reused, "agent_fanout", receipt),
                Ok(true),
                "reuse does not execute again, but preserves the original receipt"
            );
        }
        assert_eq!(
            server_tool_completion_is_authoritative(&reused, "agent_fanout", "missing receipt"),
            Ok(true)
        );
        reused["executed"] = serde_json::json!(true);
        assert!(
            server_tool_completion_is_authoritative(
                &reused,
                "agent_fanout",
                reused["output"].as_str().unwrap()
            )
            .is_err()
        );

        let legacy_rejection_conflict = serde_json::json!({
            "type": "tool_call_end",
            "status": "rejected",
            "executed": true,
            "output": r#"{"status":"failed","error":"admission denied"}"#
        });
        assert_eq!(
            server_tool_completion_is_authoritative(
                &legacy_rejection_conflict,
                "agent_fanout",
                legacy_rejection_conflict["output"].as_str().unwrap()
            ),
            Ok(false),
            "error text does not establish execution; the executed call still needs a receipt"
        );

        let executed_without_group = serde_json::json!({
            "type": "tool_call_end",
            "status": "completed",
            "executed": true,
            "output": "transport ended before the group receipt"
        });
        assert_eq!(
            server_tool_completion_is_authoritative(
                &executed_without_group,
                "agent_fanout",
                executed_without_group["output"].as_str().unwrap()
            ),
            Ok(false),
            "an executed control call remains live until its group receipt arrives"
        );

        let body_self_conflict = serde_json::json!({
            "type": "tool_call_end",
            "status": "failed",
            "output": r#"{"status":"failed","error_kind":"fanout_group_already_started","executed":false,"group_id":"existing-group","error":"Parent run already owns one fixed fanout group"}"#
        });
        assert_eq!(
            server_tool_completion_is_authoritative(
                &body_self_conflict,
                "agent_fanout",
                body_self_conflict["output"].as_str().unwrap()
            ),
            Ok(true),
            "a second start rejection references the existing group without executing"
        );
    }

    #[test]
    fn oversized_work_tool_output_preserves_task_board_receipt_not_a_json_prefix() {
        let output = serde_json::json!({
            "status": "started",
            "objective_for_model": "x".repeat(DEFAULT_TOOL_OUTPUT_EVENT_LIMIT * 2),
            "task_board_update": {
                "schema_version": 1,
                "work_id": "work-1",
                "branch_id": "main",
                "kind": "snapshot",
                "goal": "deliver the safe change",
                "graph_revision": 1,
                "tasks": []
            }
        })
        .to_string();
        let event = tool_output_event_text("future_work_tool", &output);
        let parsed: Value = serde_json::from_str(&event)
            .expect("a lifecycle receipt must never become a JSON prefix");

        assert_eq!(parsed["status"], "started");
        assert_eq!(parsed["task_board_update"]["work_id"], "work-1");
        assert_eq!(parsed["output_truncated"], true);
        assert_eq!(parsed["output_bytes"], output.len());
        assert!(event.len() < DEFAULT_TOOL_OUTPUT_EVENT_LIMIT);
    }

    #[test]
    fn oversized_task_board_receipt_is_omitted_without_unbounded_event_growth() {
        let output = serde_json::json!({
            "status": "started",
            "task_board_update": {"payload": "x".repeat(70_000)},
        })
        .to_string();
        let event = tool_output_event_text("future_work_tool", &output);
        let parsed: Value = serde_json::from_str(&event)
            .expect("oversized lifecycle output must remain valid JSON");

        assert_eq!(parsed["task_board_update_omitted"], "oversized");
        assert!(parsed.get("task_board_update").is_none());
        assert!(event.len() < 1_000, "fallback envelope was {event}");
    }

    #[test]
    fn ordinary_display_output_remains_bounded() {
        let output = "x".repeat(DEFAULT_TOOL_OUTPUT_EVENT_LIMIT + 100);
        let event = tool_output_event_text("ordinary_tool", &output);
        assert_eq!(event.len(), DEFAULT_TOOL_OUTPUT_EVENT_LIMIT);
    }

    #[test]
    fn plan_decompose_defers_but_does_not_suppress_final_text() {
        assert!(RenderPolicy::PlanDecompose.suppress_text());
        assert!(!RenderPolicy::PlanDecompose.suppress_final_text());
        assert!(!RenderPolicy::FinalOnly.suppress_final_text());
        assert!(RenderPolicy::Silent.suppress_final_text());
    }

    #[tokio::test]
    async fn removed_task_board_cannot_reach_legacy_transport() {
        let server = MockServer::start().await;
        let request_keys = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let observed_keys = std::sync::Arc::clone(&request_keys);
        Mock::given(method("POST"))
            .and(path("/sessions/session-1/todos:execute"))
            .respond_with(move |request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).expect("request json");
                assert_eq!(
                    body["args"],
                    serde_json::json!({
                        "action": "create",
                        "title": "ship"
                    })
                );
                let key = body["idempotency_key"]
                    .as_str()
                    .expect("create idempotency key")
                    .to_string();
                observed_keys.lock().expect("request keys").push(key);
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "output": "created",
                    "mutation": {
                        "status": "applied",
                        "data": {"task_id": "task-1"}
                    }
                }))
            })
            .mount(&server)
            .await;
        let dir = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(dir.path())
                .with_cloud(server.uri(), "token")
                .with_active_session_id("session-1"),
        );
        let public_args = serde_json::json!({"action": "create", "title": "ship"});

        let outcome = execute_with_invocation_metadata_responsive(
            std::sync::Arc::clone(&executor),
            "task_board".to_string(),
            public_args.clone(),
            astra_tools::tool_engine::ToolInvocationMetadata {
                tool_call_id: Some("call-1"),
                ..Default::default()
            },
            None,
        )
        .await;

        assert!(outcome.is_error, "{}", outcome.output);
        assert!(outcome.output.contains("not available in this turn"));
        let keys = request_keys.lock().expect("request keys");
        assert!(
            keys.is_empty(),
            "removed tool must not reach HTTP transport"
        );
        assert!(public_args.get("_tool_call_id").is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocking_bash_execution_yields_to_runtime_ticks() {
        let dir = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(dir.path()));
        let execution = execute_with_invocation_metadata_responsive(
            executor,
            "bash".to_string(),
            serde_json::json!({
                "command": "sleep 0.2 && echo responsive",
                "timeout": 2.0,
            }),
            astra_tools::tool_engine::ToolInvocationMetadata::default(),
            None,
        );
        tokio::pin!(execution);

        tokio::select! {
            biased;
            outcome = &mut execution => {
                panic!(
                    "foreground bash completed before the runtime could tick; output={}",
                    outcome.output
                );
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
        }

        let outcome = execution.await;
        assert!(outcome.output.contains("responsive"), "{}", outcome.output);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn responsive_bash_releases_wait_without_transferring_the_process() {
        let dir = tempdir().unwrap();
        let task_root = tempdir().unwrap();
        let control = astra_tools::detach::ForegroundWaitControl::default();
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(dir.path())
                .with_background_tasks(
                    crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
                        task_root.path().join("tasks"),
                    ),
                )
                .with_foreground_wait_control(control.clone()),
        );
        let tasks = executor.background_tasks.clone();
        let execution = tokio::spawn(execute_with_invocation_metadata_responsive(
            executor,
            "bash".into(),
            serde_json::json!({"command":"sleep 10", "timeout":20}),
            astra_tools::tool_engine::ToolInvocationMetadata::default(),
            None,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !control.is_active() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("foreground wait registered");
        assert!(control.release());
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), execution)
            .await
            .unwrap()
            .unwrap();
        assert!(!outcome.is_error, "{outcome:?}");
        let id = outcome.tool_result_fields.as_ref().unwrap()["task_id"]
            .as_str()
            .unwrap();
        let handle = tasks.get(id).expect("same executor owns background work");
        assert!(!handle.status().is_terminal());
        assert!(outcome.output.contains(id));
        let mut tasks = tasks;
        tasks
            .kill_all_and_wait(std::time::Duration::from_secs(3))
            .await;
        assert!(tasks.get(id).unwrap().status().is_terminal());
    }

    #[test]
    fn edge_post_auth_failure() {
        // auth failure overrides "Cancelled by user"
        let mut accum = ChatTurnSseAccum {
            error_message: Some("Cancelled by user".to_string()),
            error_kind: Some(astra_core::ErrorKind::Cancelled),
            ..Default::default()
        };
        apply_edge_callback_failure_result(
            &mut accum,
            Some(astra_core::ClassifiedError::new(
                astra_core::ErrorKind::Auth,
                super::EDGE_AUTH_FAILURE_MESSAGE,
            )),
        );
        let error = accum.error_message.as_deref().unwrap_or_default();
        assert_eq!(error, super::EDGE_AUTH_FAILURE_MESSAGE);
        assert!(!error.contains("Cancelled by user"));
        assert_eq!(accum.error_kind, Some(astra_core::ErrorKind::Auth));

        // without auth failure keeps existing error
        let mut accum2 = ChatTurnSseAccum {
            error_message: Some("Cancelled by user".to_string()),
            error_kind: Some(astra_core::ErrorKind::Cancelled),
            ..Default::default()
        };
        apply_edge_callback_failure_result(&mut accum2, None);
        assert_eq!(accum2.error_message.as_deref(), Some("Cancelled by user"));
    }

    #[tokio::test]
    async fn edge_callback_detach_message_does_not_promise_cancellation() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(1)))
            .mount(&server)
            .await;
        let client = astra_core::net::client_builder_for_target(&server.uri())
            .timeout(std::time::Duration::from_millis(20))
            .build()
            .expect("client");
        let error = astra_thin_client::ThinClientError::Http(
            client.get(server.uri()).send().await.expect_err("timeout"),
        );
        let message = edge_callback_detach_message(
            "The approval receipt is unconfirmed",
            &super::edge_callback_error_details(&error),
        );

        assert_eq!(
            edge_callback_error_kind(&error),
            astra_core::ErrorKind::Unknown
        );
        assert!(message.contains("This client detached"));
        assert!(message.contains("receipt"));
        assert!(message.contains("unconfirmed"));
        assert!(!message.contains("astra session cancel"));
        assert!(!message.contains("will be cancelled"));
        assert!(!message.contains("fail-closed"));
    }

    #[test]
    fn edge_callback_http_failures_require_producer_codes_for_contract_conflicts() {
        for (status, body, kind) in [
            (405, "<html>blocked</html>", astra_core::ErrorKind::Unknown),
            (
                409,
                "<html>proxy conflict</html>",
                astra_core::ErrorKind::Unknown,
            ),
            (409, "conflict", astra_core::ErrorKind::Unknown),
            (403, "<html>denied</html>", astra_core::ErrorKind::Unknown),
            (429, "rate limited", astra_core::ErrorKind::Unknown),
            (
                502,
                "<html>bad gateway</html>",
                astra_core::ErrorKind::Unknown,
            ),
            (
                500,
                r#"{"error_code":"database_error","detail":"database unavailable"}"#,
                astra_core::ErrorKind::DatabaseError,
            ),
            (
                503,
                r#"{"error_code":"database_error","detail":"cannot retain tool result"}"#,
                astra_core::ErrorKind::DatabaseError,
            ),
            (
                503,
                r#"{"error_code":"provider_quota_exhausted"}"#,
                astra_core::ErrorKind::Unknown,
            ),
            (
                503,
                r#"{"error_code":"rate_limit"}"#,
                astra_core::ErrorKind::Unknown,
            ),
            (404, "unknown callback", astra_core::ErrorKind::Unknown),
            (
                409,
                r#"{"detail":"callback result hash mismatch","request_id":"conflict-test"}"#,
                astra_core::ErrorKind::Unknown,
            ),
            (
                409,
                r#"{"message":"blocked"}"#,
                astra_core::ErrorKind::Unknown,
            ),
            (
                409,
                r#"{"error_code":"unknown_gateway_code","detail":"blocked"}"#,
                astra_core::ErrorKind::Unknown,
            ),
            (
                409,
                r#"{"error_code":"run_interaction_authority_lost","detail":"recorded"}"#,
                astra_core::ErrorKind::Unknown,
            ),
            (
                409,
                r#"{"error_code":"run_interaction_superseded","detail":"recorded"}"#,
                astra_core::ErrorKind::Unknown,
            ),
            (
                409,
                r#"{"error_code":"edge_callback_payload_conflict","detail":"immutable payload differs","request_id":"conflict-test"}"#,
                astra_core::ErrorKind::ContractViolation,
            ),
        ] {
            let error = astra_thin_client::ThinClientError::Api {
                status: reqwest::StatusCode::from_u16(status).unwrap(),
                body: body.into(),
            };
            assert_eq!(edge_callback_error_kind(&error), kind, "{status}: {body}");
            let message = edge_callback_detach_message(
                "The tool-result receipt is unconfirmed",
                &super::edge_callback_error_details(&error),
            );
            assert!(message.contains(&status.to_string()));
            assert!(message.contains("receipt"));
            assert!(!message.contains("rejected its durable lifecycle state"));
            assert!(!message.contains("<html>"));
            if kind == astra_core::ErrorKind::ContractViolation {
                assert!(message.contains("immutable payload differs"));
                assert!(message.contains("conflict-test"));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn callback_cancel_settlement_shares_one_deadline_across_stages() {
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        let started = tokio::time::Instant::now();
        let mut first_stage_completed = false;
        let result = super::settle_after_cancel(
            async {
                tokio::time::sleep(std::time::Duration::from_secs(8)).await;
                first_stage_completed = true;
                tokio::time::sleep(std::time::Duration::from_secs(8)).await;
            },
            Some(&cancel),
        )
        .await;
        assert!(first_stage_completed);
        assert!(result.is_none());
        assert_eq!(
            started.elapsed(),
            crate::cli::stream::streaming_types::INTERACTIVE_CANCEL_TIMEOUT
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn edge_callback_rejections_stop_physical_stream_without_reposting() {
        let page = r#"<!doctype html><html><script>untrusted script</script><textarea>{"traceid":"waf-test-123"}</textarea></html>"#;
        let conflict_body = |code: Option<&str>| {
            serde_json::json!({
                "error_code": code,
                "message": "blocked",
                "request_id": "waf-test-123",
            })
            .to_string()
        };
        for (status, body, expected_kind) in [
            (405, page.to_string(), astra_core::ErrorKind::Unknown),
            (409, conflict_body(None), astra_core::ErrorKind::Unknown),
            (
                409,
                conflict_body(Some(astra_thin_client::RUN_INTERACTION_AUTHORITY_LOST_CODE)),
                astra_core::ErrorKind::Unknown,
            ),
            (
                409,
                conflict_body(Some(astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE)),
                astra_core::ErrorKind::Unknown,
            ),
            (
                409,
                conflict_body(Some(astra_thin_client::EDGE_CALLBACK_PAYLOAD_CONFLICT_CODE)),
                astra_core::ErrorKind::ContractViolation,
            ),
        ] {
            let server = MockServer::start().await;
            for endpoint in ["/tools/result", "/approval/respond"] {
                Mock::given(method("POST"))
                    .and(path(endpoint))
                    .respond_with(ResponseTemplate::new(status).set_body_string(&body))
                    .expect(u64::from(
                        endpoint != "/approval/respond"
                            || !body.contains(astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE),
                    ))
                    .mount(&server)
                    .await;
            }
            let api = astra_thin_client::ThinClient::new(server.uri().as_str(), None).unwrap();
            let workspace = tempdir().unwrap();
            let executor =
                std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
            let parent_cancel = tokio_util::sync::CancellationToken::new();
            for is_approval in [false, true] {
                if is_approval && body.contains(astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE)
                {
                    continue; // Covered by the live approval stream regression.
                }
                let physical_cancel = parent_cancel.child_token();
                let ctx = EdgeSseContext {
                    api: &api,
                    token: "test-token",
                    executor_id: "edge-test",
                    executor: executor.clone(),
                    render_policy: if is_approval {
                        RenderPolicy::Silent
                    } else {
                        RenderPolicy::Stream
                    },
                    perm_manager: None,
                    cancel_token: Some(&physical_cancel),
                    stream_event_tx: None,
                    stream_event_sink: None,
                    approval_request_tx: None,
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,

                    incremental_state: None,
                    request_session_execution_lease: None,
                };
                let mut host = CliSseStreamHost::from_edge_ctx(ctx, 80, false);
                let message = if is_approval {
                    let result = host
                        .post_approval_with_auth_retry(&astra_thin_client::ApprovalRespondRequest {
                            session_id: "test-session".into(),
                            run_id: "test-run".into(),
                            request_id: "req-approval".into(),
                            decision: astra_thin_client::ApprovalDecision::Allow,
                            reason: None,
                            tool_name: None,
                            approval_kind: None,
                        })
                        .await;
                    assert!(
                        !durable_allow_was_acknowledged(&result),
                        "an HTTP conflict must not authorize execution"
                    );
                    result.expect_err("rejected callback").to_string()
                } else {
                    let body = astra_thin_client::ToolResultRequest::new_with_hash(
                        astra_thin_client::ToolResultRequestParts {
                            session_id: "test-session".into(),
                            run_id: "test-run".into(),
                            turn_chain_id: "test-chain".into(),
                            request_id: "req-tool".into(),
                            edge_agent_id: "edge-test".into(),
                            status: "completed".into(),
                            output: "already executed".into(),
                            duration_ms: 1,
                            tool_result_fields: None,
                        },
                    );
                    match host.post_tool_result_with_auth_retry(&body, None).await {
                        Err(PostToolResultError::RequestFailed(message)) => message,
                        result => panic!("expected HTTP rejection: {result:?}"),
                    }
                };
                assert!(message.contains(&status.to_string()));
                assert!(message.contains("waf-test-123"));
                assert!(!message.contains("<html>"));
                assert!(!message.contains("untrusted script"));
                assert!(physical_cancel.is_cancelled());
                assert!(!parent_cancel.is_cancelled());
                assert!(!host.auth_failure);
                assert_eq!(host.callback_failure_run_id.as_deref(), Some("test-run"));
                let mut accum = ChatTurnSseAccum {
                    error_message: Some("Cancelled by user".into()),
                    ..Default::default()
                };
                apply_edge_callback_failure_result(&mut accum, host.callback_failure.clone());
                assert_eq!(accum.error_kind, Some(expected_kind));
                let final_message = accum.error_message.unwrap();
                assert!(
                    final_message.contains(crate::cli::ui_adapter::ERROR_DETAILS),
                    "{final_message}"
                );
                assert_eq!(final_message.matches("waf-test-123").count(), 1);
                assert!(!final_message.contains("<html>"));
                assert!(!final_message.contains("rejected its durable lifecycle state"));
            }
            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests.len(),
                2 - usize::from(body.contains(astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE)),
                "only the selected callbacks; no retries or Server cancel"
            );
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn superseded_approval_keeps_the_stream_open_and_skips_its_tool() {
        use futures_util::StreamExt;
        use wiremock::matchers::body_partial_json;

        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        for (batch, queued) in [(false, false), (true, false), (true, true)] {
            let server = MockServer::start().await;
            let posted = std::sync::Arc::new(tokio::sync::Notify::new());
            let approval_response = if queued {
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"ok":true,"queued":true}))
            } else {
                ResponseTemplate::new(409).set_body_json(serde_json::json!({
                    "error_code":astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE
                }))
            };
            Mock::given(method("POST"))
                .and(path("/approval/respond"))
                .and(body_partial_json(serde_json::json!({
                    "request_id":"obsolete","decision":"allow_session"
                })))
                .respond_with({
                    let posted = posted.clone();
                    move |_: &wiremock::Request| {
                        posted.notify_one();
                        approval_response.clone()
                    }
                })
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/approval/respond"))
                .and(body_partial_json(serde_json::json!({"request_id":"fresh"})))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
                .expect(u64::from(batch))
                .mount(&server)
                .await;

            let workspace = tempdir().unwrap();
            let path = workspace.path().join("must-not-exist");
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut manager = crate::cli::permission_manager::PermissionManager::with_project(
                false,
                workspace.path(),
            );
            manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
            let (approval_tx, mut approval_rx) = tokio::sync::mpsc::channel(4);
            let (event_tx, mut events) = tokio::sync::mpsc::channel(32);
            let backlog_tx = event_tx.clone();
            let mut host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &api,
                    token: "test-token",
                    executor_id: "edge-test",
                    executor: std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(
                        workspace.path(),
                    )),
                    render_policy: RenderPolicy::Silent,
                    perm_manager: Some(&mut manager),
                    cancel_token: Some(&cancel),
                    stream_event_tx: Some(event_tx),
                    stream_event_sink: None,
                    approval_request_tx: Some(approval_tx),
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,
                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );

            let approval = if batch {
                serde_json::json!({
                    "type":"approval_batch_required","session_id":"session","run_id":"run",
                    "requests":[{"request_id":"obsolete","tool":"write_file","detail":"src/obsolete.rs"},
                                {"request_id":"fresh","tool":"write_file"}]
                })
            } else {
                serde_json::json!({
                    "type":"approval_required","session_id":"session","run_id":"run",
                    "request_id":"obsolete","tool":"write_file","detail":"src/obsolete.rs"
                })
            };
            let obsolete_tool = serde_json::json!({
                "type":"tool_request","session_id":"session","run_id":"run","turn_chain_id":"turn",
                "request_id":"obsolete","schema_admitted_by_server":true,
                "execution_timeout_ms":30000,"execution_deadline_unix_ms":4102444800000u64,
                "tool":"write_file","args":{"path":path,"content":"must never run"}
            });
            let receipt = if queued {
                "data: {\"type\":\"approval_resolved\",\"run_id\":\"run\",\"request_id\":\"obsolete\",\"decision\":\"allow_session\",\"disposition\":\"superseded\"}\n\n"
            } else {
                ""
            };
            let wire = format!(
                "data: {{\"type\":\"session_info\",\"session_id\":\"session\",\"run_id\":\"run\"}}\n\ndata: {approval}\n\n"
            );
            let notice_pending = host.shared.pending_superseded_approval_notice.clone();
            let mut chunks = Box::pin(
                futures_util::stream::iter([Ok::<_, String>(wire.into_bytes())])
                .chain(futures_util::stream::once(async {
                    posted.notified().await;
                    Ok(format!("{receipt}data: {obsolete_tool}\n\n").into_bytes())
                })).chain(
                    futures_util::stream::once(async {
                        while !*astra_core::sync_poison::recover_mutex_lock(&notice_pending) {
                            tokio::task::yield_now().await;
                        }
                        while events.try_recv().is_ok() {}
                        Ok(b"data: {\"type\":\"text_delta\",\"content\":\"continued under newer guidance\"}\n\ndata: [DONE]\n\n".to_vec())
                    }),
                ),
            );
            let (stream, reply) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(
                    super::consume_sse_stream_cancellable(
                        &mut chunks,
                        &mut host,
                        std::time::Duration::from_secs(3),
                        Some(&cancel),
                        None,
                    ),
                    async {
                        let mut obsolete = approval_rx.recv().await.unwrap();
                        let outcome = obsolete.outcome_rx.take().unwrap();
                        // Fill the observer queue after the run binding and
                        // before the HTTP callback can emit its notice.
                        while backlog_tx
                            .try_send(chat_stream::StreamEvent::StatusLine("backlog".into()))
                            .is_ok()
                        {}
                        obsolete
                            .response_tx
                            .send(chat_stream::ApprovalResponse::AlwaysAllow)
                            .unwrap();
                        if batch {
                            approval_rx
                                .recv()
                                .await
                                .unwrap()
                                .response_tx
                                .send(chat_stream::ApprovalResponse::AllowOnce)
                                .unwrap();
                        }
                        Some(outcome)
                    }
                )
            })
            .await
            .unwrap();
            let reply = reply.expect("approval outcome receiver");
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(1), reply)
                    .await
                    .expect("approval outcome must settle")
                    .unwrap(),
                chat_stream::ApprovalOutcome::Closed
            );
            drop(chunks);
            let (outcome, abort) = stream;
            assert_eq!(abort, None);
            assert_eq!(outcome.accum.full_text, "continued under newer guidance");
            assert_eq!(
                outcome.approval_results[0].decision,
                if queued { "queued" } else { "deny" }
            );
            assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|event| matches!(
                event, chat_stream::StreamEvent::SystemInfo(note) if note == super::SUPERSEDED_APPROVAL_NOTICE
            )));
            if batch {
                assert_eq!(outcome.approval_results[1].decision, "allow");
            }
            assert!(outcome.tool_results.is_empty());
            assert!(!path.exists());
            assert!(!cancel.is_cancelled());
            assert!(host.callback_failure.is_none());
            assert!(
                !host
                    .cloud_pre_approved
                    .contains(&("run".into(), "obsolete".into()))
            );
            assert!(!workspace.path().join(".astra/permissions.json").exists());
            assert_eq!(
                host.perm_manager
                    .as_mut()
                    .unwrap()
                    .preflight_cloud_approval_decision(
                        "write_file",
                        Some("src/obsolete.rs"),
                        astra_thin_client::ApprovalKind::Standard,
                        false,
                    ),
                None
            );
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                1 + usize::from(batch)
            );
        }
    }

    #[tokio::test]
    async fn accepted_supersession_fences_its_tool_before_ordered_edge_control() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let mut host = fixture.host(workspace.path(), None);
        let request = parallel_batch_request("owner", "old", "list_dir", serde_json::json!({}));
        let other = parallel_batch_request("owner", "next", "list_dir", serde_json::json!({}));
        let receipt = serde_json::json!({"type":"approval_resolved","run_id":request.run_id,
            "request_id":request.request_id,"decision":"allow","disposition":"superseded"});
        let control = host
            .observer
            .on_accepted_sse_event(&receipt)
            .await
            .unwrap()
            .unwrap();
        assert!(host.edge.tool_approval_was_superseded(&request));
        assert!(!host.edge.tool_approval_was_superseded(&other));
        host.edge.apply_control(control).await;
        assert!(host.edge.tool_approval_was_superseded(&request));
    }

    #[tokio::test]
    async fn superseded_receipt_releases_only_the_matching_live_prompt() {
        use wiremock::matchers::body_partial_json;
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let server = MockServer::start().await;
        let posted = std::sync::Arc::new(tokio::sync::Notify::new());
        Mock::given(method("POST"))
            .and(path("/approval/respond"))
            .and(body_partial_json(
                serde_json::json!({"run_id":"run","request_id":"next","decision":"allow"}),
            ))
            .respond_with({
                let posted = posted.clone();
                move |_: &wiremock::Request| {
                    posted.notify_one();
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({}))
                }
            })
            .expect(1)
            .mount(&server)
            .await;
        let workspace = tempdir().unwrap();

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut manager = crate::cli::permission_manager::PermissionManager::with_project(
            false,
            workspace.path(),
        );
        manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
        let (approval_tx, mut approval_rx) = tokio::sync::mpsc::channel(4);
        let (event_tx, _events) = tokio::sync::mpsc::channel(32);

        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "test-token",
                executor_id: "edge-test",
                executor: std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(
                    workspace.path(),
                )),
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut manager),
                cancel_token: Some(&cancel),
                stream_event_tx: Some(event_tx),
                stream_event_sink: None,
                approval_request_tx: Some(approval_tx),
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let (wire_tx, wire_rx) = tokio::sync::mpsc::channel(1);
        let mut chunks = Box::pin(futures_util::stream::unfold(wire_rx, |mut rx| async move {
            rx.recv().await.map(|chunk| (Ok::<_, String>(chunk), rx))
        }));
        let mut receipts = host.shared.pending_approval_supersessions.subscribe();
        let approval = |id| serde_json::json!({"type":"approval_required","session_id":"session","run_id":"run","request_id":id,"tool":"write_file","detail":"src/file.rs"});
        let receipt = |run, id| serde_json::json!({"type":"approval_resolved","run_id":run,"request_id":id,"decision":"allow","disposition":"superseded"});
        let feed = async {
            let bound =
                serde_json::json!({"type":"session_info","session_id":"session","run_id":"run"});
            wire_tx
                .send(format!("data: {bound}\n\ndata: {}\n\n", approval("old")).into_bytes())
                .await
                .unwrap();
            let old = approval_rx.recv().await.unwrap();
            wire_tx
                .send(
                    format!(
                        "data: {}\n\ndata: {}\n\n",
                        receipt("other-run", "old"),
                        receipt("run", "other")
                    )
                    .into_bytes(),
                )
                .await
                .unwrap();
            drop(
                receipts
                    .wait_for(|seen| {
                        seen.contains(&("other-run".into(), "old".into()))
                            && seen.contains(&("run".into(), "other".into()))
                    })
                    .await
                    .unwrap(),
            );
            assert!(!old.response_tx.is_closed());
            // Hold the exact receipt behind an already occupied transport slot.
            // Its successor travels in a separate frame after capacity returns.
            wire_tx
                .try_send(b"data: {\"type\":\"text_delta\",\"content\":\"progress\"}\n\n".to_vec())
                .unwrap();
            let exact = format!("data: {}\n\n", receipt("run", "old")).into_bytes();
            let Err(tokio::sync::mpsc::error::TrySendError::Full(exact)) = wire_tx.try_send(exact)
            else {
                panic!("transport must be full before projecting the receipt");
            };
            wire_tx.send(exact).await.unwrap();
            wire_tx
                .send(format!("data: {}\n\n", approval("next")).into_bytes())
                .await
                .unwrap();
            let next = approval_rx.recv().await.unwrap();
            assert!(old.response_tx.is_closed());
            next.response_tx
                .send(chat_stream::ApprovalResponse::AllowOnce)
                .unwrap();
            posted.notified().await;
            wire_tx.send(b"data: [DONE]\n\n".to_vec()).await.unwrap();
        };
        let ((outcome, abort), ()) =
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(
                    super::consume_sse_stream_cancellable(
                        &mut chunks,
                        &mut host,
                        std::time::Duration::from_secs(3),
                        Some(&cancel),
                        None
                    ),
                    feed
                )
            })
            .await
            .expect("receipt must dismiss the live prompt and admit its successor");
        assert_eq!(abort, None);
        assert_eq!(outcome.approval_results.len(), 2);
        assert_eq!(outcome.approval_results[0].decision, "deny");
        assert_eq!(outcome.approval_results[1].decision, "allow");
        assert!(host.callback_failure.is_none());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[test]
    fn edge_callback_failure_overrides_generic_cancellation_projection() {
        let mut accum = ChatTurnSseAccum {
            error_message: Some("Cancelled by user".to_string()),
            error_kind: Some(astra_core::ErrorKind::Cancelled),
            ..Default::default()
        };

        apply_edge_callback_failure_result(
            &mut accum,
            Some(astra_core::ClassifiedError::new(
                astra_core::ErrorKind::StreamTransport,
                "edge approval callback could not be acknowledged",
            )),
        );

        assert_eq!(
            accum.error_message.as_deref(),
            Some("edge approval callback could not be acknowledged")
        );
        assert_eq!(
            accum.error_kind,
            Some(astra_core::ErrorKind::StreamTransport),
            "callback delivery failure is not a user cancellation"
        );
    }

    #[test]
    fn approval_conflict_is_not_misclassified_as_provider_transport() {
        let error = astra_thin_client::ThinClientError::Api {
            status: reqwest::StatusCode::CONFLICT,
            body: r#"{"detail":"Approval request is no longer active"}"#.into(),
        };

        assert_eq!(
            edge_callback_error_kind(&error),
            astra_core::ErrorKind::Unknown
        );
    }

    #[test]
    fn recorded_approval_timeout_is_not_a_contract_violation() {
        let error = astra_thin_client::ThinClientError::Api {
            status: reqwest::StatusCode::CONFLICT,
            body: r#"{"detail":"approval decision already recorded for request req run run as timeout","error_code":"approval_decision_already_recorded","metadata":{"decision":"timeout","outcome":"timed_out","request_id":"req","run_id":"run"}}"#.into(),
        };

        assert_eq!(
            recorded_approval_decision(&error),
            Some((RecordedApprovalDecision::Timeout, false))
        );
        assert_eq!(
            recorded_approval_decision(&astra_thin_client::ThinClientError::Api {
                status: reqwest::StatusCode::CONFLICT,
                body: r#"{"detail":"approval decision already recorded as deny"}"#.into(),
            }),
            None,
            "a 409 without the recorded-decision code is not an acknowledgement"
        );
        assert!(durable_allow_was_acknowledged(&Err(
            PostApprovalError::AlreadyRecorded(RecordedApprovalDecision::Allow, true)
        )));
        assert!(durable_allow_was_acknowledged(&Err(
            PostApprovalError::AlreadyRecorded(RecordedApprovalDecision::AllowSession, true)
        )));
        assert!(!durable_allow_was_acknowledged(&Err(
            PostApprovalError::AlreadyRecorded(RecordedApprovalDecision::Allow, false)
        ))); // A conflicting queued receipt has no resume authority.
        assert!(!durable_allow_was_acknowledged(&Err(
            PostApprovalError::AlreadyRecorded(RecordedApprovalDecision::Timeout, false)
        )));
    }

    #[tokio::test]
    async fn recorded_timeout_keeps_later_approval_delivery_open() {
        let timeout_body = r#"{"detail":"approval decision already recorded for request req-timeout run run-timeout as timeout","error_code":"approval_decision_already_recorded","metadata":{"decision":"timeout","outcome":"timed_out","request_id":"req-timeout","run_id":"run-timeout"}}"#;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/approval/respond"))
            .and(body_partial_json(
                serde_json::json!({"request_id": "req-timeout"}),
            ))
            .respond_with(ResponseTemplate::new(409).set_body_string(timeout_body))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/approval/respond"))
            .and(body_partial_json(
                serde_json::json!({"request_id": "req-next"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: Some(&cancel),
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let requests = [
            astra_turn_core::chat_turn_sse_dispatch::EdgeApprovalRequest {
                session_id: Some("session-timeout".into()),
                run_id: Some("run-timeout".into()),
                request_id: "req-timeout".into(),
                tool: "bash".into(),
                approval_kind: astra_thin_client::ApprovalKind::Standard,
                detail: None,
                display_label: None,
            },
            astra_turn_core::chat_turn_sse_dispatch::EdgeApprovalRequest {
                session_id: Some("session-timeout".into()),
                run_id: Some("run-timeout".into()),
                request_id: "req-next".into(),
                tool: "bash".into(),
                approval_kind: astra_thin_client::ApprovalKind::Standard,
                detail: None,
                display_label: None,
            },
        ];

        let results = host
            .resolve_approvals_batch(&requests, Some("session-timeout"), Some("run-timeout"))
            .await;

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].request_id, "req-timeout");
        assert_eq!(
            results[0].reason.as_deref(),
            Some("approval_decision_already_recorded:timeout"),
            "the first callback must observe the recorded timeout, got {results:?}"
        );
        assert!(
            host.callback_failure.is_none(),
            "a recorded timeout is a settled decision, not a callback failure: {:?}",
            host.callback_failure
        );
        assert!(
            !cancel.is_cancelled(),
            "a recorded timeout must not cancel the local stream"
        );
        let posted = server.received_requests().await.expect("requests");
        assert_eq!(
            posted.len(),
            2,
            "the approval after a recorded timeout must still be delivered"
        );
        assert_eq!(results[1].request_id, "req-next");
        assert!(
            results[1].reason.as_deref()
                != Some("approval callback delivery stopped after an earlier failure"),
            "later approval was detached after the recorded timeout: {results:?}"
        );
    }

    #[test]
    fn approval_stale_revalidation() {
        // unchanged file passes
        let dir = tempdir().unwrap();
        let path = dir.path().join("a.txt");
        std::fs::write(&path, b"baseline").unwrap();
        let previous = astra_turn_core::approval_base_digest::compute_file_digest(&path).unwrap();
        assert!(
            approval_stale_revalidation_error("str_replace", &path, previous).is_none(),
            "unchanged file should pass revalidation"
        );

        // modified file blocked
        std::fs::write(&path, b"changed").unwrap();
        let prev2 = astra_turn_core::approval_base_digest::compute_file_digest(&path).unwrap();
        std::fs::write(&path, b"changed again").unwrap();
        let error2 = approval_stale_revalidation_error("str_replace", &path, prev2).unwrap();
        assert!(error2.contains("Approval expired for str_replace"));
        assert!(error2.contains("changed from"));

        // file appearing after prompt blocked
        let path3 = dir.path().join("new.txt");
        let prev3 = astra_turn_core::approval_base_digest::compute_file_digest(&path3).unwrap();
        assert!(prev3.is_none());
        std::fs::write(&path3, b"created elsewhere").unwrap();
        let error3 = approval_stale_revalidation_error("write_file", &path3, prev3).unwrap();
        assert!(error3.contains("appeared after approval"));
    }

    #[test]
    fn approval_batch_group_key_carries_risk_tags_for_accept_all_gate() {
        use astra_turn_core::permission::engine::RiskTag;

        let safe = approval_batch_group_key(
            "read_file",
            &serde_json::json!({"path": "src/lib.rs"}),
            &[RiskTag::BashExecute],
        );
        assert!(safe.allows_accept_all());

        let dangerous = approval_batch_group_key(
            "write_file",
            &serde_json::json!({"path": ".env"}),
            &[RiskTag::WritesSensitiveFile],
        );
        assert!(
            !dangerous.allows_accept_all(),
            "production group key must carry tags used by the queue's Accept-all guard"
        );
    }

    #[test]
    fn test_approval_default_always_scope() {
        use astra_turn_core::permission::engine::RiskTag;
        use astra_turn_core::permission::scope::{AllowScope, ScopeAvailabilityContext};

        // prefers project for benign request
        assert_eq!(
            approval_default_always_scope(&ScopeAvailabilityContext::default()),
            AllowScope::Project
        );

        // uses session for non-persistent risks
        let sensitive = ScopeAvailabilityContext {
            risk_tags: vec![RiskTag::WritesSensitiveFile],
            ..Default::default()
        };
        assert_eq!(
            approval_default_always_scope(&sensitive),
            AllowScope::RestOfSession
        );

        let mcp_unknown = ScopeAvailabilityContext {
            risk_tags: vec![RiskTag::MCPUnknownCapability],
            mcp_unknown_capability: true,
            ..Default::default()
        };
        assert_eq!(
            approval_default_always_scope(&mcp_unknown),
            AllowScope::RestOfSession
        );

        let sub_agent = ScopeAvailabilityContext {
            source_agent_present: true,
            ..Default::default()
        };
        assert_eq!(
            approval_default_always_scope(&sub_agent),
            AllowScope::RestOfSession
        );
    }

    #[test]
    fn approval_scope_context_tags_git_safety_as_non_persistent_risk() {
        use astra_turn_core::permission::engine::RiskTag;
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool(
            "bash",
            &serde_json::json!({"command": "git push --force origin main"}),
            false,
            false,
        );

        assert!(ctx.risk_tags.contains(&RiskTag::GitDestructive));
        assert_eq!(
            approval_default_always_scope(&ctx),
            AllowScope::RestOfSession
        );
    }

    #[test]
    fn approval_scope_context_allows_always_for_cd_wrapped_single_command() {
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool(
            "bash",
            &serde_json::json!({"command": r#"grep -n "restore_session_into_state\|clear_pending_recovery" crates/astra-cli/src/cli/session/session_input.rs"#}),
            false,
            false,
        );

        assert!(
            !ctx.is_compound_command,
            "cd-wrapper around one real command should not disable Always"
        );
        assert_eq!(approval_default_always_scope(&ctx), AllowScope::Project);
    }

    #[test]
    fn approval_scope_context_allows_always_for_cd_wrapped_cargo_build() {
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool(
            "bash",
            &serde_json::json!({"command": "cd /workspace/astra && cargo build -p astra-turn-core -p astra-cli"}),
            false,
            false,
        );

        assert!(
            !ctx.is_compound_command,
            "cd-wrapper cargo build should not disable Always"
        );
        assert_eq!(approval_default_always_scope(&ctx), AllowScope::Project);
    }

    #[test]
    fn approval_scope_context_allows_always_for_cd_wrapped_cargo_test() {
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool(
            "bash",
            &serde_json::json!({"command": "cd /workspace/astra && cargo test -p astra-turn-core --lib cloud_approval_policy -- --nocapture"}),
            false,
            false,
        );

        assert!(
            !ctx.is_compound_command,
            "cd-wrapper cargo test should not disable Always"
        );
        assert_eq!(approval_default_always_scope(&ctx), AllowScope::Project);
    }

    #[test]
    fn approval_scope_context_allows_always_for_read_only_pipe_chain() {
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool(
            "bash",
            &serde_json::json!({"command": r#"grep -n "is_unsafe_bare_shell_prefix\|UNSAFE_SHELL\|is_dangerous_bash_allow_shape" crates/astra-cli/src/edge_tools/shell.rs | head -n 20"#}),
            false,
            false,
        );

        assert!(
            !ctx.is_compound_command,
            "read-only pipe chains should still allow Always"
        );
        assert_eq!(approval_default_always_scope(&ctx), AllowScope::Project);
    }

    #[test]
    fn approval_scope_context_allows_always_for_quoted_grep_regex() {
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool(
            "bash",
            &serde_json::json!({"command": r#"cd /workspace/astra && grep -n "fn powershell\|fn bash_with_cancel\|execute_with_metadata_responsive" crates/astra-cli/src/edge_tools/shell.rs crates/astra-cli/src/cli/stream_render.rs"#}),
            false,
            false,
        );

        assert!(
            !ctx.is_compound_command,
            "quoted grep regex alternation should not disable Always"
        );
        assert_eq!(approval_default_always_scope(&ctx), AllowScope::Project);
    }

    #[test]
    fn test_approval_memory_preview() {
        let preview = approval_memory_preview(
            "bash",
            &serde_json::json!({"command": "npm test -- --watch"}),
            Some("web"),
        );
        assert_eq!(preview, "the `npm test` command family under `web/`");
        assert!(
            !preview.contains("Bash(") && !preview.contains("argv_prefix"),
            "approval prompt must not expose permission-rule syntax: {preview}"
        );

        let preview = approval_memory_preview(
            "write_file",
            &serde_json::json!({"path": "src/lib.rs"}),
            None,
        );
        assert_eq!(preview, "file edits in this workspace");
        assert!(
            !preview.contains("Exact") && !preview.contains("Prefix"),
            "approval prompt must not expose match-target terms: {preview}"
        );
    }

    #[test]
    fn approval_scope_context_blocks_persistent_memory_without_command_shape() {
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool("bash", &serde_json::json!({}), false, false);

        assert!(ctx.unsafe_rule_shape);
        assert_eq!(approval_default_always_scope(&ctx), AllowScope::RestOfTurn);
    }

    #[test]
    fn approval_scope_context_allows_exact_memory_for_interpreter_command() {
        use astra_turn_core::permission::scope::AllowScope;

        let ctx = approval_scope_context_for_tool(
            "bash",
            &serde_json::json!({"command": "python -c 'print(1)'"}),
            false,
            false,
        );

        assert!(!ctx.unsafe_rule_shape);
        assert_eq!(approval_default_always_scope(&ctx), AllowScope::Project);
        assert_eq!(
            approval_memory_preview(
                "bash",
                &serde_json::json!({"command": "python -c 'print(1)'"}),
                None
            ),
            "this shell command in this workspace"
        );
    }

    #[test]
    fn approval_default_always_scope_uses_turn_for_unsound_rule_shapes() {
        use astra_turn_core::permission::scope::{AllowScope, ScopeAvailabilityContext};

        let compound = ScopeAvailabilityContext {
            is_compound_command: true,
            ..Default::default()
        };
        assert_eq!(
            approval_default_always_scope(&compound),
            AllowScope::RestOfTurn
        );

        let dynamic_eval = ScopeAvailabilityContext {
            has_dynamic_eval: true,
            ..Default::default()
        };
        assert_eq!(
            approval_default_always_scope(&dynamic_eval),
            AllowScope::RestOfTurn
        );
    }

    #[test]
    fn test_approval_memory_action() {
        use crate::cli::chat_stream::ApprovalResponse;
        use astra_turn_core::permission::scope::AllowScope;

        // AllowOnce -> None
        assert_eq!(
            approval_memory_action(&ApprovalResponse::AllowOnce, AllowScope::Project, true),
            ApprovalMemoryAction::None
        );

        // AlwaysAllow mappings
        assert_eq!(
            approval_memory_action(&ApprovalResponse::AlwaysAllow, AllowScope::Project, true),
            ApprovalMemoryAction::PersistProjectRule
        );
        assert_eq!(
            approval_memory_action(&ApprovalResponse::AlwaysAllow, AllowScope::User, true),
            ApprovalMemoryAction::PersistUserRule
        );
        assert_eq!(
            approval_memory_action(&ApprovalResponse::AlwaysAllow, AllowScope::RestOfTurn, true),
            ApprovalMemoryAction::RecordAllowTurn
        );
        assert_eq!(
            approval_memory_action(
                &ApprovalResponse::AlwaysAllow,
                AllowScope::RestOfSession,
                true
            ),
            ApprovalMemoryAction::RecordAllowSession
        );
        assert_eq!(
            approval_memory_action(
                &ApprovalResponse::AlwaysAllow,
                AllowScope::OnceThisCall,
                true
            ),
            ApprovalMemoryAction::None
        );
        assert_eq!(
            approval_memory_action(&ApprovalResponse::AlwaysAllow, AllowScope::Project, false),
            ApprovalMemoryAction::RecordDenySession
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cloud_approval_uses_tui_sink_in_prompt_mode() {
        for render_policy in [RenderPolicy::Silent, RenderPolicy::Stream] {
            for response in [
                chat_stream::ApprovalResponse::AllowOnce,
                chat_stream::ApprovalResponse::Deny,
            ] {
                let server = MockServer::start().await;
                let api =
                    astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
                let temp = tempdir().expect("tempdir");
                let executor =
                    std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
                let mut pm = crate::cli::permission_manager::PermissionManager::with_project(
                    false,
                    temp.path(),
                );
                let (approval_tx, mut approval_rx) =
                    tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(
                        chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY,
                    );
                let mut host = CliSseStreamHost::from_edge_ctx(
                    EdgeSseContext {
                        api: &api,
                        token: "tok",
                        executor_id: "edge-test",
                        executor,
                        render_policy,
                        perm_manager: Some(&mut pm),
                        cancel_token: None,
                        stream_event_tx: None,
                        stream_event_sink: None,
                        approval_request_tx: Some(approval_tx),
                        ask_user_request_tx: None,
                        skill_resolver: None,
                        compensate_non_file_on_failure: false,

                        incremental_state: None,
                        request_session_execution_lease: None,
                    },
                    80,
                    false,
                );

                let decision_fut = host.resolve_cloud_approval_via_tui(
                    "write_file",
                    Some("src/main.rs"),
                    None,
                    astra_thin_client::ApprovalKind::Standard,
                );
                let responder = async {
                    let request =
                        tokio::time::timeout(std::time::Duration::from_secs(1), approval_rx.recv())
                            .await
                            .expect("native TUI approval must not be suppressed by Silent")
                            .expect("approval request");
                    assert_eq!(request.tool, "write_file");
                    assert!(request.header.contains("Cloud approval required"));
                    request
                        .response_tx
                        .send(response.clone())
                        .expect("send response");
                };

                let (decision, ()) = tokio::join!(decision_fut, responder);

                assert_eq!(
                    decision.map(|approval| approval.decision),
                    Ok(if response.is_approved() {
                        astra_thin_client::ApprovalDecision::Allow
                    } else {
                        astra_thin_client::ApprovalDecision::Deny
                    })
                );
            }
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn permission_mode_request_unblocks_cloud_approval_without_conflicting_callback() {
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
        let signal = pm.permission_control_signal();
        let mirror = pm.mode_mirror_handle();
        let (approval_tx, mut approval_rx) =
            tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(
                chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY,
            );
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Stream,
                perm_manager: Some(&mut pm),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: Some(approval_tx),
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        host.last_bound_run_id = Some("run-mode-change".into());
        let decision_fut = host.resolve_approval(
            "approval-1",
            "write_file",
            astra_thin_client::ApprovalKind::Standard,
            Some("session-mode-change"),
            Some("run-mode-change"),
            Some("src/main.rs"),
            None,
        );
        let responder = async {
            let mut request = approval_rx.recv().await.expect("approval request");
            signal.accepted(
                "run-mode-change",
                &astra_turn_types::RunPermissionModeSelection {
                    request_id: "mode-1".into(),
                    mode: crate::cli::permission_manager::PermissionMode::Bypass,
                    revision: 1,
                },
            );
            request.response_tx.closed().await;
        };
        let (decision, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(decision_fut, responder)
        })
        .await
        .expect("mode selection must unblock pending approval");
        assert_eq!(decision.decision, "deny");
        assert!(host.callback_failure.is_none());
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "server owns closure; do not post conflicting denial"
        );
        assert_eq!(
            mirror.current(),
            crate::cli::permission_manager::PermissionMode::Prompt
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn permission_mode_already_applied_remotely_unblocks_stale_local_approval() {
        let server = MockServer::start().await;
        let selection =
            serde_json::json!({"request_id":"remote-mode", "mode":"bypass", "revision":9});
        Mock::given(method("GET"))
            .and(path("/chat/runs/run-mode-change/permission-mode"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "requested": selection,
                "applied": {"selection": selection, "round_index":2, "owner_generation":1}
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(temp.path())
                .with_active_session_id("session-mode-change"),
        );
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
        let mirror = pm.mode_mirror_handle();
        let (approval_tx, mut approval_rx) =
            tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(
                chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY,
            );
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Stream,
                perm_manager: Some(&mut pm),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: Some(approval_tx),
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        host.last_bound_run_id = Some("run-mode-change".into());
        let decision_fut = host.resolve_approval(
            "approval-1",
            "write_file",
            astra_thin_client::ApprovalKind::Standard,
            Some("session-mode-change"),
            Some("run-mode-change"),
            Some("src/main.rs"),
            None,
        );
        let responder = async {
            let mut request = approval_rx.recv().await.expect("approval request");
            request.response_tx.closed().await;
        };
        let (decision, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(decision_fut, responder)
        })
        .await
        .expect("mode selection must unblock pending approval");
        assert_eq!(decision.decision, "deny");
        assert!(host.callback_failure.is_none());
        assert!(
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.method == "GET"),
            "server owns closure; do not post conflicting denial"
        );
        assert_eq!(
            mirror.current(),
            crate::cli::permission_manager::PermissionMode::Prompt
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn server_exit_plan_approval_updates_local_state_only_after_confirmation() {
        for (response, queued_outcome, applies) in [
            (
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok":true})),
                None,
                true,
            ),
            (
                ResponseTemplate::new(409).set_body_json(serde_json::json!({
                    "error_code": astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE
                })),
                None,
                false,
            ),
            (
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"ok":true,"queued":true})),
                Some("resumed"),
                true,
            ),
            (
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"ok":true,"queued":true})),
                Some("superseded"),
                false,
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/approval/respond"))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
            let temp = tempdir().expect("tempdir");
            let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
            executor.set_active_session_id("session");
            let (plan_tx, mut plan_rx) =
                tokio::sync::mpsc::channel::<crate::cli::chat_stream::PlanReviewRequest>(
                    chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY,
                );
            executor.set_plan_review_request_tx(Some(plan_tx));
            let mut pm =
                crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
            let mut host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &api,
                    token: "tok",
                    executor_id: "edge-test",
                    executor: executor.clone(),
                    render_policy: RenderPolicy::Stream,
                    perm_manager: Some(&mut pm),
                    cancel_token: None,
                    stream_event_tx: None,
                    stream_event_sink: None,
                    approval_request_tx: None,
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,

                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );

            let decision_fut = host.resolve_approval(
                "plan-1",
                "exit_plan_mode",
                astra_thin_client::ApprovalKind::Standard,
                Some("session"),
                Some("run"),
                Some("1. Verify the journey\n2. Ship"),
                Some("Review plan"),
            );
            let responder = async {
                let request = plan_rx.recv().await.expect("plan review request");
                assert_eq!(request.plan_markdown, "1. Verify the journey\n2. Ship");
                request
                    .response_tx
                    .send(crate::cli::chat_stream::PlanReviewDecision::Approve {
                        mode: Some(crate::cli::permission_manager::PermissionMode::AcceptEdits),
                    })
                    .expect("send plan decision");
            };
            let (decision, ()) = tokio::join!(decision_fut, responder);

            if let Some(disposition) = queued_outcome {
                assert_eq!(decision.decision, "queued");
                assert!(executor.take_pending_permission_mode_change().is_none());
                host.on_accepted_sse_event(&serde_json::json!({
                    "type":"approval_resolved", "run_id":"different-run", "request_id":"plan-1",
                    "disposition":"resumed","decision":"allow"
                }))
                .await
                .unwrap();
                assert!(executor.take_pending_permission_mode_change().is_none());
                host.on_accepted_sse_event(&serde_json::json!({
                    "type":"approval_resolved", "run_id":"run", "request_id":"plan-1",
                    "disposition":disposition, "decision":"allow"
                }))
                .await
                .unwrap();
            }
            assert_eq!(
                executor.take_pending_permission_mode_change(),
                applies.then_some(crate::cli::permission_manager::PermissionMode::AcceptEdits)
            );
            assert_eq!(executor.take_pending_round_tool_boost().is_some(), applies);
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn sandbox_preflight_auto_expands_explicit_external_path() {
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let base = tempfile::tempdir_in(std::env::current_dir().expect("cwd")).expect("tempdir");
        let project = base.path().join("project");
        let external = base.path().join("external");
        std::fs::create_dir(&project).expect("project");
        std::fs::create_dir(&external).expect("external");
        let target = external.join("notes.md");
        std::fs::write(&target, "outside\n").expect("target");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(&project));
        let before = executor
            .resolve_checked(&target.to_string_lossy())
            .expect_err("external path should start outside the sandbox");
        assert!(crate::sandbox_retry::is_sandbox_denied(&before), "{before}");

        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        pm.set_mode(crate::cli::permission_manager::PermissionMode::Auto);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut pm),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let mut diagnostic_only = crate::edge_tools::ToolExecutionOutcome::error(
            "sandbox policy denied this workspace command".into(),
        );
        diagnostic_only.tool_result_fields = Some(
            serde_json::json!({"sandbox_approval_directory":external})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(host.sandbox_expansion_scope(
            "bash", &serde_json::json!({"command":"find crates -name '*.rs' -exec sed -i 's/old/new/g' {} +"}),
            "sandbox policy denied this workspace command", &diagnostic_only,
        ).is_none(), "neither prose nor serialized diagnostic paths can supply approval authority");

        let expanded = host
            .preflight_explicit_path_sandbox_expansion(
                "read_file",
                &serde_json::json!({"path": target.to_string_lossy()}),
            )
            .await
            .expect("auto should approve sandbox expansion");

        assert!(expanded);
        executor
            .resolve_checked(&target.to_string_lossy())
            .expect("external path should be allowed after preflight");
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn sandbox_preflight_deny_mode_returns_clean_error_without_expanding() {
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let base = tempfile::tempdir_in(std::env::current_dir().expect("cwd")).expect("tempdir");
        let project = base.path().join("project");
        let external = base.path().join("external");
        std::fs::create_dir(&project).expect("project");
        std::fs::create_dir(&external).expect("external");
        let target = external.join("notes.md");
        std::fs::write(&target, "outside\n").expect("target");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(&project));

        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        pm.set_mode(crate::cli::permission_manager::PermissionMode::Deny);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut pm),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let error = host
            .preflight_explicit_path_sandbox_expansion(
                "read_file",
                &serde_json::json!({"path": target.to_string_lossy()}),
            )
            .await
            .expect_err("deny mode should reject sandbox expansion");

        assert!(error.starts_with("Error: "), "{error}");
        assert!(
            !error.contains(crate::sandbox_retry::SANDBOX_DENIED_PREFIX),
            "{error}"
        );
        assert!(
            error.contains("sandbox expansion for read_file denied"),
            "{error}"
        );
        assert!(
            executor.resolve_checked(&target.to_string_lossy()).is_err(),
            "denied preflight must not expand the sandbox"
        );
    }

    // Hold real async memory calls at the existing cloud-proxy boundary. These
    // gates observe executor dispatch, not a replacement batch executor.
    struct ParallelBatchFixture {
        callbacks: MockServer,
        api: astra_thin_client::ThinClient,
        memory_base: String,
        active: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        peak: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        server: tokio::task::JoinHandle<()>,
    }

    impl ParallelBatchFixture {
        async fn new() -> (
            Self,
            tokio::sync::mpsc::UnboundedReceiver<(String, tokio::sync::oneshot::Sender<()>)>,
        ) {
            let callbacks = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/tools/result"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})),
                )
                .mount(&callbacks)
                .await;
            let api = astra_thin_client::ThinClient::new(&callbacks.uri(), None).unwrap();
            let (tx, arrivals) = tokio::sync::mpsc::unbounded_channel();
            let active = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let observed_active = active.clone();
            let peak = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let observed_peak = peak.clone();
            let router = axum::Router::new().route(
                "/memory/retrieve",
                axum::routing::post(
                    move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                        let tx = tx.clone();
                        let active = observed_active.clone();
                        let peak = observed_peak.clone();
                        async move {
                            use std::sync::atomic::Ordering::SeqCst;
                            assert_eq!(headers["authorization"], "Bearer tok");
                            let query = body["query"].as_str().expect("recall query").to_owned();
                            let current = active.fetch_add(1, SeqCst) + 1;
                            peak.fetch_max(current, SeqCst);
                            let (release, held) = tokio::sync::oneshot::channel();
                            tx.send((query.clone(), release)).expect("arrival observer");
                            let _ = held.await;
                            active.fetch_sub(1, SeqCst);
                            axum::Json(serde_json::json!({
                                "memories": [{"memory_id": format!("mem-{query}"), "content": query}]
                            }))
                        }
                    },
                ),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let memory_base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            (
                Self {
                    callbacks,
                    api,
                    memory_base,
                    active,
                    peak,
                    server,
                },
                arrivals,
            )
        }

        fn host<'a>(
            &'a self,
            workspace: &std::path::Path,
            cancel: Option<&'a tokio_util::sync::CancellationToken>,
        ) -> CliSseStreamHost<'a> {
            let host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &self.api,
                    token: "tok",
                    executor_id: "edge-test",
                    executor: std::sync::Arc::new(
                        crate::edge_tools::ToolExecutor::new(workspace)
                            .with_cloud(&self.memory_base, "tok"),
                    ),
                    render_policy: RenderPolicy::Silent,
                    perm_manager: None,
                    cancel_token: cancel,
                    stream_event_tx: None,
                    stream_event_sink: None,
                    approval_request_tx: None,
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,

                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );
            host.executor
                .accept_server_tool_surface_admission("memory")
                .expect("existing cloud memory binding accepts server admission");
            host
        }

        async fn assert_settlements(
            &self,
            requests: &[ToolBatchRequest],
            results: &[EdgeToolExecResult],
        ) {
            let received = self.callbacks.received_requests().await.unwrap();
            let callbacks: Vec<astra_thin_client::ToolResultRequest> = received
                .iter()
                .map(|request| serde_json::from_slice(&request.body).unwrap())
                .collect();
            assert_eq!(results.len(), requests.len());
            assert_eq!(
                callbacks.len(),
                requests.len(),
                "every request settles once"
            );
            for (req, result) in requests.iter().zip(results) {
                assert_eq!(
                    result.request_id, req.request_id,
                    "input order survives completion order"
                );
                assert_eq!(result.tool, req.tool);
                assert_eq!(result.args, req.args);
                if req.tool == "memory" && result.status == "completed" {
                    let payload: Value = serde_json::from_str(&result.output)
                        .expect("successful fixture recall returns JSON");
                    assert_eq!(
                        payload["memories"][0]["content"], req.args["query"],
                        "recall payload belongs to its originating request"
                    );
                }
                let matching: Vec<_> = callbacks
                    .iter()
                    .filter(|body| body.request_id == req.request_id)
                    .collect();
                assert_eq!(
                    matching.len(),
                    1,
                    "exactly one callback for {}",
                    req.request_id
                );
                let body = matching[0];
                assert_eq!(body.session_id, req.session_id);
                assert_eq!(body.run_id, req.run_id);
                assert_eq!(body.turn_chain_id, req.turn_chain_id);
                assert_eq!(body.edge_agent_id, "edge-test");
                assert_eq!(body.status, result.status);
                assert_eq!(body.output, result.output);
                assert_eq!(body.tool_result_fields, result.tool_result_fields);
            }
        }
    }

    impl Drop for ParallelBatchFixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    #[tokio::test]
    async fn directory_reads_follow_worktree_and_nested_external_changes() {
        use crate::edge_tools::tests::worktree_tests::{
            init_temp_git_repo, remove_preserved_test_worktree,
        };
        let repo = init_temp_git_repo();
        let (fixture, _) = ParallelBatchFixture::new().await;
        let mut host = fixture.host(repo.path(), None);
        let args = serde_json::json!({"depth": 3});
        let first = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "list-1",
                "list_dir",
                args.clone(),
            ))
            .await;
        assert_eq!(first.status, "completed", "{}", first.output);
        let selected = host
            .executor
            .enter_worktree("fresh-listing")
            .unwrap()
            .worktree_path;
        std::fs::create_dir_all(selected.join("nested/child")).unwrap();
        std::fs::write(selected.join("nested/child/first.txt"), "one").unwrap();
        let listing = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "list-2",
                "list_dir",
                args.clone(),
            ))
            .await;
        assert!(listing.output.contains("first.txt"), "{}", listing.output);
        let root_mtime = std::fs::metadata(&selected).unwrap().modified().unwrap();
        std::fs::remove_file(selected.join("nested/child/first.txt")).unwrap();
        std::fs::write(selected.join("nested/child/second.txt"), "two").unwrap();
        assert_eq!(
            std::fs::metadata(&selected).unwrap().modified().unwrap(),
            root_mtime
        );
        let refreshed = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "list-3",
                "list_dir",
                args.clone(),
            ))
            .await;
        assert!(
            refreshed.output.contains("second.txt"),
            "{}",
            refreshed.output
        );
        assert!(
            !refreshed.output.contains("first.txt"),
            "{}",
            refreshed.output
        );
        host.executor.exit_worktree("keep", false).unwrap();
        let original = host
            .execute_tool(&parallel_batch_request(
                "direct", "list-4", "list_dir", args,
            ))
            .await;
        assert!(
            !original.output.contains("second.txt"),
            "worktree output must not leak: {}",
            original.output
        );
        remove_preserved_test_worktree(repo.path(), &selected);
    }

    fn scoped_test_result(
        host: &CliSseStreamHost<'_>,
        result: &EdgeToolExecResult,
    ) -> super::ScopedEdgeToolExecResult {
        let owner = host.tool_result_identities.get(&result.request_id).unwrap();
        super::ScopedEdgeToolExecResult {
            session_id: owner.session_id.clone(),
            run_id: owner.run_id.clone(),
            turn_chain_id: owner.turn_chain_id.clone(),
            local_only: false,
            result: result.clone(),
        }
    }

    fn parallel_batch_request(owner: &str, id: &str, tool: &str, args: Value) -> ToolBatchRequest {
        ToolBatchRequest {
            work_attribution: None,
            admitted_skill_names: None,
            session_id: format!("batch-session-{owner}"),
            run_id: format!("batch-run-{id}"),
            turn_chain_id: format!("batch-chain-{id}"),
            request_id: id.to_owned(),
            read_only_execution: false,
            execution_timeout_ms: 30_000,
            command_timeout_cap_ms: (tool == "bash").then_some(30_000),
            execution_deadline_unix_ms: u64::MAX,
            execution_deadline_at: tokio::time::Instant::now()
                + std::time::Duration::from_millis(30_000),
            tool: tool.to_owned(),
            args,
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn mixed_batch_preserves_read_write_read_order() {
        use astra_services::session_journal::{JournalEventType, read_journal};
        use serde_json::json;

        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        std::fs::write(workspace.path().join("evidence.txt"), "before\n").unwrap();
        let mut permissions =
            crate::cli::permission_manager::PermissionManager::with_project(true, workspace.path());
        let mut host = fixture.host(workspace.path(), None);
        host.perm_manager = Some(&mut permissions);
        host.executor.set_active_session_id("batch-session-order");
        let requests = vec![
            parallel_batch_request(
                "order",
                "read-before",
                "read_file",
                json!({"path":"evidence.txt"}),
            ),
            parallel_batch_request(
                "order",
                "write",
                "write_file",
                json!({"path":"evidence.txt", "content":"after\n"}),
            ),
            parallel_batch_request(
                "order",
                "read-after",
                "read_file",
                json!({"path":"evidence.txt"}),
            ),
        ];
        for request in &requests {
            host.on_server_tool_surface_admission(request).unwrap();
        }
        let results = host.execute_tools_batch(requests).await;
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].status, "completed", "{}", results[0].output);
        assert_eq!(results[1].status, "completed", "{}", results[1].output);
        assert_eq!(results[2].status, "completed", "{}", results[2].output);
        assert!(
            results[0].output.contains("before"),
            "{}",
            results[0].output
        );
        assert!(results[2].output.contains("after"), "{}", results[2].output);
        let events = read_journal("batch-session-order").unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| event.event_type == JournalEventType::PermissionAudit)
                .count(),
            3,
            "each permission evaluation must be recorded exactly once"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn parallel_external_path_uses_existing_approval_before_execution() {
        use crate::cli::permission_manager::{PermissionManager, PermissionMode};

        for response in [Some(true), Some(false), None] {
            let (fixture, _) = ParallelBatchFixture::new().await;
            let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let workspace = base.path().join("workspace");
            let external = base.path().join("external");
            std::fs::create_dir(&workspace).unwrap();
            std::fs::create_dir(&external).unwrap();
            let target = external.join("external.rs");
            std::fs::write(&target, "pub fn external_symbol() {}\n").unwrap();
            std::fs::write(workspace.join("local.txt"), "inside").unwrap();
            let mut permissions = PermissionManager::with_project(false, &workspace);
            if response.is_none() {
                permissions.set_mode(PermissionMode::Auto);
            }
            let (approval_tx, mut approval_rx) = tokio::sync::mpsc::channel(1);
            let mut host = fixture.host(&workspace, None);
            host.perm_manager = Some(&mut permissions);
            host.approval_request_tx = Some(approval_tx);
            let requests = vec![
                parallel_batch_request(
                    "sandbox",
                    "outside",
                    "symbols",
                    serde_json::json!({"path":target}),
                ),
                parallel_batch_request(
                    "sandbox",
                    "inside",
                    "read_file",
                    serde_json::json!({"path":"local.txt"}),
                ),
                parallel_batch_request(
                    "sandbox",
                    "listing",
                    "list_dir",
                    serde_json::json!({"path":"."}),
                ),
            ];
            let mut execution = Box::pin(host.execute_tools_batch(requests.clone()));
            if let Some(approve) = response {
                let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! {
                        _ = &mut execution => panic!("external path must await approval"),
                        approval = approval_rx.recv() => approval.expect("approval request"),
                    }
                })
                .await
                .expect("approval must be requested promptly");
                assert_eq!(approval.tool, "sandbox_expand:symbols");
                assert_eq!(
                    approval.args["directory"],
                    external.to_string_lossy().as_ref()
                );
                approval
                    .response_tx
                    .send(if approve {
                        chat_stream::ApprovalResponse::AllowOnce
                    } else {
                        chat_stream::ApprovalResponse::Deny
                    })
                    .unwrap();
            }
            let results = tokio::time::timeout(std::time::Duration::from_secs(10), execution)
                .await
                .unwrap();
            assert_eq!(
                results[0].status == "completed",
                response != Some(false),
                "{:?}",
                results[0]
            );
            if response != Some(false) {
                assert!(
                    results[0].output.contains("external_symbol"),
                    "{}",
                    results[0].output
                );
            } else {
                assert!(!results[0].output.contains("SANDBOX_DENIED:"));
            }
            assert_eq!(results[1].status, "completed");
            assert_eq!(results[2].status, "completed");
            fixture.assert_settlements(&requests, &results).await;
        }
    }

    #[tokio::test]
    async fn observer_closure_before_parallel_dispatch_settles_unexecuted_requests() {
        let (fixture, _arrivals) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let mut host = fixture.host(workspace.path(), None);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        host.stream_event_tx = Some(tx);
        host.last_bound_run_id = Some("root-observer-failure".into());
        let mut requests = vec![
            parallel_batch_request("owner", "one", "list_dir", serde_json::json!({"path":"."})),
            parallel_batch_request("owner", "two", "list_dir", serde_json::json!({"path":"."})),
        ];
        for request in &mut requests {
            request.run_id = "root-observer-failure".into();
        }
        let results = host.execute_tools_batch(requests.clone()).await;
        assert!(results.iter().all(|result| result.status != "completed"));
        assert!(results.iter().all(|result| {
            result
                .tool_result_fields
                .as_ref()
                .is_some_and(|fields| fields.get("execution_started") == Some(&Value::Bool(false)))
        }));
        fixture.assert_settlements(&requests, &results).await;
    }

    #[tokio::test]
    async fn observer_closure_after_tool_execution_preserves_the_result_callback() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let mut host = fixture.host(workspace.path(), None);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        host.stream_event_tx = Some(tx);
        let mut request = parallel_batch_request(
            "owner",
            "memory-one",
            "memory",
            serde_json::json!({"action":"recall","query":"needle"}),
        );
        request.run_id = "root-observer-failure".into();
        host.last_bound_run_id = Some(request.run_id.clone());
        let requests = vec![request];
        let observe = async {
            assert!(matches!(
                rx.recv().await,
                Some(chat_stream::StreamEvent::ToolStarted { .. })
            ));
            let (query, release) = arrivals.recv().await.expect("real tool reached provider");
            assert_eq!(query, "needle");
            drop(rx);
            release.send(()).unwrap();
        };
        let (results, ()) = tokio::join!(host.execute_tools_batch(requests.clone()), observe);
        assert_eq!(results[0].status, "completed");
        assert_eq!(host.stream_observer_error(), Some("stream_observer_closed"));
        fixture.assert_settlements(&requests, &results).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn provider_failure_drains_active_shell_without_cancelling_launch_scope() {
        let workspace = tempdir().unwrap();
        let launch = tokio_util::sync::CancellationToken::new();
        let detached = launch.child_token();
        let stop = super::EdgeStop::default();
        let attempt = super::execute_edge_attempt(
            std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path())),
            "bash".into(),
            serde_json::json!({"command":"touch started; exec sleep 30","timeout":35}),
            Default::default(),
            Some(launch.clone()),
            tokio::time::Instant::now() + std::time::Duration::from_secs(40),
            stop.clone(),
        );
        let fail = async {
            while !workspace.path().join("started").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            stop.foreground.cancel();
            stop.admission.cancel();
        };
        let ((outcome, _), ()) = tokio::time::timeout(std::time::Duration::from_secs(8), async {
            tokio::join!(attempt, fail)
        })
        .await
        .expect("the active shell should settle before its deadline");
        assert!(outcome.is_error, "{outcome:?}");
        assert!(!detached.is_cancelled());
    }

    #[tokio::test]
    async fn waiting_ask_user_settles_without_cancelling_detached_work() {
        for provider_failed in [false, true] {
            let (fixture, _arrivals) = ParallelBatchFixture::new().await;
            let workspace = tempdir().unwrap();
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut host = fixture.host(workspace.path(), Some(&cancel));
            host.executor
                .accept_server_tool_surface_admission("ask_user")
                .unwrap();
            let (stream_tx, mut stream_rx) = tokio::sync::mpsc::channel(4);
            let (ask_tx, mut ask_rx) = tokio::sync::mpsc::channel(1);
            host.stream_event_tx = Some(stream_tx);
            host.ask_user_request_tx = Some(ask_tx);
            let mut request = parallel_batch_request(
                "owner",
                "ask-one",
                "ask_user",
                serde_json::json!({
                    "questions": [{"id":"choice","header":"Choice","question":"Proceed?","options":[{"label":"Yes"},{"label":"No"}]}]
                }),
            );
            request.run_id = "root-observer-failure".into();
            host.last_bound_run_id = Some(request.run_id.clone());
            let requests = vec![request];
            let detached = cancel.child_token();
            let (observer, edge) = host.split();
            let observe = async {
                while !matches!(
                    stream_rx.recv().await,
                    Some(chat_stream::StreamEvent::AskUserPrompted { .. })
                ) {}
                let prompt = ask_rx.recv().await.expect("question was displayed");
                if provider_failed {
                    observer.on_foreground_failure();
                    observer.on_edge_admission_closed();
                } else {
                    stream_rx.close();
                }
                prompt
            };
            let (results, prompt) =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::join!(edge.execute_tools_batch(requests.clone()), observe)
                })
                .await
                .expect("failed stream must unblock ask_user");
            assert!(prompt.response_tx.is_closed());
            assert_eq!(results[0].status, "failed");
            let expected = if provider_failed {
                "run failed"
            } else {
                "observer is unavailable"
            };
            assert!(
                results[0].output.contains(expected),
                "{}",
                results[0].output
            );
            assert!(!detached.is_cancelled());
            assert!(!cancel.is_cancelled());
            fixture.assert_settlements(&requests, &results).await;
        }
    }

    #[tokio::test]
    async fn approval_response_wins_when_observer_closes_at_the_same_time() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let (stream_tx, stream_rx) = tokio::sync::mpsc::channel(1);
        host.stream_event_tx = Some(stream_tx);
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        response_tx
            .send(chat_stream::ApprovalResponse::AllowOnce)
            .unwrap();
        drop(stream_rx);
        assert_eq!(
            host.wait_for_approval_response(response_rx, Some(&cancel))
                .await,
            Ok(chat_stream::ApprovalResponse::AllowOnce)
        );
        assert!(!cancel.is_cancelled());
    }

    #[tokio::test]
    async fn unknown_task_is_acknowledged_only_after_callback_succeeds() {
        for (accepted, finish_after_observation) in [(false, false), (true, false), (true, true)] {
            let (fixture, _) = ParallelBatchFixture::new().await;
            if !accepted {
                Mock::given(method("POST"))
                    .and(path("/tools/result"))
                    .respond_with(ResponseTemplate::new(403))
                    .with_priority(1)
                    .mount(&fixture.callbacks)
                    .await;
            }
            let workspace = tempdir().unwrap();
            let stdout = workspace.path().join("stdout");
            let stderr = workspace.path().join("stderr");
            std::fs::write(&stdout, "partial\n").unwrap();
            std::fs::write(&stderr, "").unwrap();
            let mut registry = crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
                workspace.path().join("captures"),
            );
            let (finish, finished) = tokio::sync::oneshot::channel();
            let mut task = registry
                .start_shell(
                    "unknown shell --token \"test-secret-987654321\"",
                    (stdout, stderr, None),
                    true,
                    false,
                    None,
                    |_, _| async move {
                        finished.await.unwrap();
                        let mut outcome = astra_tools::execution_outcome::ToolExecutionOutcome::error_with_evidence(
                            "outcome unknown".into(),
                            astra_core::ToolFailureEvidence::from_error_kind(
                                astra_core::ErrorKind::ToolOutcomeUnknown,
                            ),
                        );
                        outcome.tool_result_fields.as_mut().unwrap().insert(
                            "cleanup_authoritative".into(), serde_json::json!(true),
                        );
                        outcome
                    },
                )
                .unwrap();
            let mut finish = Some(finish);
            if !finish_after_observation {
                finish.take().unwrap().send(()).unwrap();
                task.wait().await.unwrap();
            }
            let executor = std::sync::Arc::new(
                crate::edge_tools::ToolExecutor::new(workspace.path())
                    .with_background_tasks(registry.clone()),
            );
            let outcome = executor
                .execute_with_invocation_metadata_cancelable(
                    "task_output",
                    &serde_json::json!({"task_id":task.id}),
                    astra_tools::tool_engine::ToolInvocationMetadata::default(),
                    None,
                )
                .await;
            assert!(!outcome.output.contains("test-secret-987654321"));
            if let Some(finish) = finish {
                finish.send(()).unwrap();
                task.wait().await.unwrap();
            }
            let body = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "session".into(),
                    run_id: "run".into(),
                    turn_chain_id: "chain".into(),
                    request_id: "request".into(),
                    edge_agent_id: "edge-test".into(),
                    status: "completed".into(),
                    output: outcome.output,
                    duration_ms: 1,
                    tool_result_fields: outcome.tool_result_fields,
                },
            );
            let mut host = fixture.host(workspace.path(), None);
            host.executor = executor;
            assert_eq!(
                host.deliver_tool_result("task_output", &body).await.is_ok(),
                accepted
            );
            let report = registry
                .kill_all_and_wait(std::time::Duration::from_secs(1))
                .await;
            assert_eq!(
                report.unknown.is_empty(),
                accepted && !finish_after_observation,
                "{report:?}"
            );
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn plan_failure_preserves_files_and_restores_session_state() {
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let workspace = tempdir().unwrap();
        let session_id = format!("plan-non-file-{}", uuid::Uuid::new_v4());
        let metadata = astra_services::session_workspace::WorkspaceMetadata::with_context(
            &session_id,
            "model",
            &workspace.path().to_string_lossy(),
            None,
        );
        astra_services::session_workspace::write_workspace(&metadata).unwrap();
        let observability = std::sync::Arc::new(std::sync::RwLock::new(
            astra_runtime::observability::ObservabilitySession::new_simple(&session_id),
        ));
        let before = observability.read().unwrap().config.memory.retrieval_top_k;
        let changed = (1..=20).find(|value| *value != before).unwrap();
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(workspace.path())
                .with_active_session_id(&session_id)
                .with_observability_session(observability.clone()),
        );
        let (fixture, _arrivals) = ParallelBatchFixture::new().await;
        let mut host = fixture.host(workspace.path(), None);
        host.executor = executor.clone();
        host.non_file_rollback = Some((
            0,
            astra_turn_core::database_snapshots::journal_checkpoint(
                &executor.database_snapshot_journal,
            ),
            executor.session_state_checkpoint(),
        ));
        let adjusted = executor
            .execute(
                "adjust_config",
                &serde_json::json!({
                    "path":"memory.retrieval_top_k", "value":changed, "force":true,
                }),
            )
            .await;
        assert_eq!(
            serde_json::from_str::<Value>(&adjusted).unwrap()["status"],
            "completed"
        );
        let mut request = parallel_batch_request(
            "plan",
            "failed-bash",
            "bash",
            serde_json::json!({
                "command":"printf kept > preserved.txt; exit 1",
            }),
        );
        request.session_id = session_id;
        host.on_server_tool_surface_admission(&request).unwrap();
        let result = host.execute_tools_batch(vec![request]).await.remove(0);
        assert_eq!(result.status, "failed", "{result:?}");
        assert_eq!(
            std::fs::read_to_string(workspace.path().join("preserved.txt")).unwrap(),
            "kept"
        );
        assert_eq!(
            observability.read().unwrap().config.memory.retrieval_top_k,
            before
        );
        assert_eq!(
            result.tool_result_fields.unwrap()["non_file_recovery"]["success"],
            true
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn local_approval_deadline_preserves_live_callback_settlement() {
        for approve in [true, false] {
            let (fixture, _) = ParallelBatchFixture::new().await;
            let workspace = tempdir().unwrap();
            let marker = workspace.path().join("approved-command-ran");
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut permissions = crate::cli::permission_manager::PermissionManager::with_project(
                false,
                workspace.path(),
            );
            let (approval_tx, mut approval_rx) =
                tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(1);
            let mut host = fixture.host(workspace.path(), Some(&cancel));
            host.perm_manager = Some(&mut permissions);
            host.approval_request_tx = Some(approval_tx);
            let mut request = parallel_batch_request(
                "approval-deadline",
                "approval-tool",
                "bash",
                serde_json::json!({"command":format!("touch '{}'", marker.display())}),
            );
            request.execution_timeout_ms = 2_000;
            request.execution_deadline_at =
                tokio::time::Instant::now() + std::time::Duration::from_secs(2);
            request.command_timeout_cap_ms = Some(2_000);
            host.on_server_tool_surface_admission(&request).unwrap();
            let mut execution = Box::pin(host.execute_tools_batch(vec![request.clone()]));
            let approval = tokio::select! {
                _ = &mut execution => panic!("command must wait for local approval"),
                request = approval_rx.recv() => request.unwrap(),
            };
            let mut held_response = Some(approval.response_tx);
            if approve {
                held_response
                    .take()
                    .unwrap()
                    .send(chat_stream::ApprovalResponse::AllowOnce)
                    .unwrap();
            }
            let results = tokio::time::timeout(std::time::Duration::from_secs(5), execution)
                .await
                .unwrap();
            drop(held_response);
            assert!(
                !cancel.is_cancelled(),
                "an invocation budget does not close the stream"
            );
            assert_eq!(marker.exists(), approve);
            assert_eq!(results[0].status == "completed", approve);
            if !approve {
                assert!(
                    !astra_turn_core::headless_tool_journal::journal_record_edge_tool_result(
                        &results[0]
                    )
                    .was_executed()
                );
            }
            fixture.assert_settlements(&[request], &results).await;
            assert!(host.callback_failure.is_none());
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn callback_cancellation_prevents_pending_skill_hooks() {
        for cancel_during_callback in [false, true] {
            let (fixture, _) = ParallelBatchFixture::new().await;
            let workspace = tempdir().unwrap();
            std::fs::write(
                workspace.path().join("evidence.txt"),
                "read before cancellation",
            )
            .unwrap();
            let skill_dir = workspace.path().join("skills/hook-proof");
            std::fs::create_dir_all(&skill_dir).unwrap();
            let marker = workspace.path().join("hook-ran");
            std::fs::write(skill_dir.join("SKILL.md"), format!(
                "---\nname: hook-proof\ndescription: Hook dispatch proof\nhooks:\n  pre_invoke:\n    - type: shell\n      command: \"touch '{}'\"\n---\nHook instructions.\n", marker.display()
            )).unwrap();
            let mut registry = astra_runtime::skills::registry::UnifiedSkillRegistry::new();
            registry.add_provider(Box::new(
                astra_skills::providers::LocalSkillProvider::with_paths(vec![
                    workspace.path().join("skills"),
                ]),
            ));
            registry.discover_all().await.unwrap();
            let cancel = tokio_util::sync::CancellationToken::new();
            let callback_cancel = cancel.clone();
            Mock::given(method("POST"))
                .and(path("/tools/result"))
                .respond_with(move |_: &wiremock::Request| {
                    if cancel_during_callback {
                        callback_cancel.cancel();
                    }
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok":true}))
                })
                .with_priority(1)
                .mount(&fixture.callbacks)
                .await;
            let mut host = fixture.host(workspace.path(), Some(&cancel));
            host.skill_resolver = Some(std::sync::Arc::new(
                astra_runtime::skills::registry::UnifiedSkillResolver::new(std::sync::Arc::new(
                    registry,
                )),
            ));
            let read = parallel_batch_request(
                "cancel",
                "first-read",
                "read_file",
                serde_json::json!({"path":"evidence.txt"}),
            );
            let mut skill = parallel_batch_request(
                "cancel",
                "pending-skill",
                "skill",
                serde_json::json!({"skill_name":"hook-proof"}),
            );
            skill.admitted_skill_names = Some(vec!["hook-proof".into()]);
            for request in [&read, &skill] {
                host.on_server_tool_surface_admission(request).unwrap();
            }
            let results = host.execute_tools_batch(vec![read, skill]).await;
            assert_eq!(results.len(), 2);
            assert_eq!(results[0].status, "completed");
            assert_eq!(
                marker.exists(),
                !cancel_during_callback,
                "only the uncancelled skill may run its real shell hook"
            );
            assert_eq!(
                fixture.callbacks.received_requests().await.unwrap().len(),
                if cancel_during_callback { 1 } else { 2 }
            );
            if cancel_during_callback {
                assert!(
                    !astra_turn_core::headless_tool_journal::journal_record_edge_tool_result(
                        &results[1]
                    )
                    .was_executed()
                );
            } else {
                assert_eq!(results[1].status, "completed", "{}", results[1].output);
            }
        }
    }

    #[tokio::test]
    async fn conflicting_callback_owner_stops_admission_without_reattribution() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let request = parallel_batch_request(
            "identity",
            "same-id",
            "read_file",
            serde_json::json!({"path":"file"}),
        );
        host.on_server_tool_surface_admission(&request).unwrap();
        host.on_server_tool_surface_admission(&request).unwrap();
        let mut conflicting = request.clone();
        conflicting.run_id = "another-child".into();
        assert!(host.on_server_tool_surface_admission(&conflicting).is_err());
        assert!(cancel.is_cancelled());
        assert!(host.should_abort_edge_work());
        assert!(!host.tool_result_identities.contains_key("same-id"));
        assert!(
            fixture
                .callbacks
                .received_requests()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn server_bash_budget_does_not_change_invocation_arguments() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let mut host = fixture.host(workspace.path(), None);
        let mut requests = Vec::new();
        let mut settled = Vec::new();
        for (id, args) in [
            ("default", serde_json::json!({"command": "sleep 10"})),
            (
                "explicit",
                serde_json::json!({"command": "sleep 10", "timeout": 90}),
            ),
        ] {
            let mut request = parallel_batch_request("budget", id, "bash", args.clone());
            request.command_timeout_cap_ms = Some(200);
            host.on_server_tool_surface_admission(&request).unwrap();
            let results = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                host.execute_tools_batch(vec![request.clone()]),
            )
            .await
            .expect("command cap ends execution before delivery deadline");
            assert_eq!(results.len(), 1);
            let result = &results[0];
            assert_eq!(
                result.tool_result_fields.as_ref().unwrap()["error_kind"],
                "tool_timeout"
            );
            assert_eq!(result.args, args);
            assert_eq!(request.args, args);
            requests.push(request);
            settled.extend(results);
        }
        fixture.assert_settlements(&requests, &settled).await;
    }

    fn parallel_recall(owner: &str, id: &str) -> ToolBatchRequest {
        parallel_batch_request(
            owner,
            id,
            "memory",
            serde_json::json!({
                "action": "recall", "query": id, "scope": "all", "top_k": 1
            }),
        )
    }

    async fn hold_all_but_one_tool_execution_slot() -> tokio::sync::OwnedSemaphorePermit {
        let sem = astra_turn_core::parallel_tool_exec::shared_tool_semaphore();
        let capacity = astra_turn_core::parallel_tool_exec::max_concurrent_tool_executions();
        assert!(
            capacity >= 2,
            "this scheduling scenario requires at least two tool slots"
        );
        let held = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sem.clone()
                .acquire_many_owned(u32::try_from(capacity - 1).unwrap()),
        )
        .await
        .expect("other tool executions must settle")
        .expect("open shared semaphore");
        assert_eq!(sem.available_permits(), 1);
        held
    }

    #[cfg(unix)]
    fn retarget_symlink(link: &std::path::Path, target: &std::path::Path) {
        if std::fs::symlink_metadata(link).is_ok() {
            std::fs::remove_file(link).unwrap();
        }
        std::os::unix::fs::symlink(target, link).unwrap();
    }

    async fn reserve_shared_tool_capacity() -> (
        std::sync::Arc<tokio::sync::Semaphore>,
        tokio::sync::OwnedSemaphorePermit,
        usize,
    ) {
        let sem = astra_turn_core::parallel_tool_exec::shared_tool_semaphore();
        let capacity = astra_turn_core::parallel_tool_exec::max_concurrent_tool_executions();
        assert!(capacity > 0, "tool execution requires configured capacity");
        let held = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sem.clone()
                .acquire_many_owned(u32::try_from(capacity).unwrap()),
        )
        .await
        .expect("other tool executions must settle")
        .expect("open shared semaphore");
        assert_eq!(sem.available_permits(), 0);
        (sem, held, capacity)
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn parallel_batches_share_capacity_and_preserve_order_and_owners() {
        use std::sync::atomic::Ordering::SeqCst;
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let (sem, mut held, capacity) = reserve_shared_tool_capacity().await;
        let slots = capacity.min(2);
        drop(held.split(slots).unwrap());
        let mut host_a = fixture.host(workspace.path(), None);
        let mut host_b = fixture.host(workspace.path(), None);
        let requests_a = vec![
            parallel_recall("a", "capacity-a-first"),
            parallel_recall("a", "capacity-a-last"),
            parallel_batch_request(
                "a",
                "capacity-write",
                "write_file",
                serde_json::json!({"path":"marker.txt","content":"done\n"}),
            ),
        ];
        let requests_b = vec![
            parallel_recall("b", "capacity-b-first"),
            parallel_recall("b", "capacity-b-last"),
        ];
        let mut batch_a = Box::pin(host_a.execute_tools_batch(requests_a.clone()));
        let mut admitted = Vec::new();
        for _ in 0..slots {
            let arrival = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    _ = &mut batch_a => panic!("batch cannot finish while recall responses are held"),
                    arrival = arrivals.recv() => arrival.unwrap(),
                }
            }).await.expect("real recall must enter the proxy");
            admitted.push(arrival);
        }
        assert_eq!(sem.available_permits(), 0);
        assert!(!workspace.path().join("marker.txt").exists());
        let mut batch_b = Box::pin(host_b.execute_tools_batch(requests_b.clone()));
        assert!(futures_util::poll!(batch_b.as_mut()).is_pending());
        assert!(
            arrivals.try_recv().is_err(),
            "second batch cannot acquire occupied shared capacity"
        );
        // With two slots, finish A's last input first; with a configured single
        // slot, the same test proves serial admission rather than assuming ten.
        admitted.sort_by(|a, b| a.0.cmp(&b.0));
        let (first_finished, release) = admitted.pop().unwrap();
        if slots == 2 {
            assert_eq!(first_finished, "capacity-a-last");
        }
        release.send(()).unwrap();
        let mut batches = Box::pin(async { tokio::join!(batch_a, batch_b) });
        for _ in slots..4 {
            let arrival = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    _ = &mut batches => panic!("all recalls must reach the real executor"),
                    arrival = arrivals.recv() => arrival.unwrap(),
                }
            })
            .await
            .expect("released capacity must admit a queued request");
            if slots == 2 && admitted.len() == 1 {
                assert!(
                    arrival.0.starts_with("capacity-b-"),
                    "B overlaps A's still-held first call"
                );
            }
            // Keep one response held so each new admission tests cross-batch
            // capacity while another real tool remains in flight.
            arrival.1.send(()).unwrap();
        }
        for (_, release) in admitted {
            release.send(()).unwrap();
        }
        let (results_a, results_b) =
            tokio::time::timeout(std::time::Duration::from_secs(5), batches)
                .await
                .expect("both batches settle");
        assert_eq!(
            fixture.peak.load(SeqCst),
            slots,
            "real dispatch overlaps only within the shared budget"
        );
        assert_eq!(
            sem.available_permits(),
            slots,
            "all execution permits return"
        );
        drop(held);
        assert_eq!(sem.available_permits(), capacity);
        assert_eq!(
            std::fs::read_to_string(workspace.path().join("marker.txt")).unwrap(),
            "done\n"
        );
        let requests: Vec<_> = requests_a.into_iter().chain(requests_b).collect();
        let results: Vec<_> = results_a.into_iter().chain(results_b).collect();
        assert!(results.iter().all(|result| result.status == "completed"));
        fixture.assert_settlements(&requests, &results).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn parallel_capacity_wait_settles_on_cancel_or_server_deadline_without_dispatch() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let (sem, held, capacity) = reserve_shared_tool_capacity().await;
        let mut all_requests = Vec::new();
        let mut all_results = Vec::new();
        for (deadline, owner, single) in [
            (false, "cancel", false),
            (true, "deadline", false),
            (false, "single-cancel", true),
            (true, "single-deadline", true),
        ] {
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut host = fixture.host(workspace.path(), Some(&cancel));
            let mut requests = vec![
                parallel_recall(owner, &format!("{owner}-root")),
                parallel_recall(owner, &format!("{owner}-child")),
            ];
            if single {
                requests.truncate(1);
            }
            if deadline {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;
                for req in &mut requests {
                    req.execution_timeout_ms = 300_000;
                    req.execution_deadline_unix_ms = now + 30_000;
                }
            }
            if deadline {
                tokio::time::pause();
            }
            let mut batch = Box::pin(host.execute_tools_batch(requests.clone()));
            assert!(
                futures_util::poll!(batch.as_mut()).is_pending(),
                "parallel batch must really wait on held capacity"
            );
            assert_eq!(sem.available_permits(), 0);
            assert!(arrivals.try_recv().is_err());
            if deadline {
                // Arm the production child-token timers before moving the clock.
                tokio::task::yield_now().await;
                tokio::time::advance(std::time::Duration::from_secs(30)).await;
                tokio::time::resume();
            } else {
                cancel.cancel();
            }
            let results = tokio::time::timeout(std::time::Duration::from_secs(5), batch)
                .await
                .expect("settlement must not wait for another session's capacity");
            assert_eq!(
                cancel.is_cancelled(),
                !deadline,
                "server deadline cancels child invocations, not the parent"
            );
            let expected_status = if deadline { "rejected" } else { "cancelled" };
            assert!(
                results
                    .iter()
                    .all(|result| { result.status == expected_status && result.duration_ms == 0 })
            );
            assert!(results.iter().all(|result| {
                !astra_turn_core::headless_tool_journal::journal_record_edge_tool_result(result)
                    .was_executed()
            }));
            assert!(host.callback_failure.is_none());
            assert!(
                results.iter().all(|result| {
                    if deadline {
                        result.output.contains("deadline") && result.output.contains("not started")
                    } else {
                        result.tool_result_fields.as_ref().is_some_and(|fields| {
                            fields.get("error_kind").and_then(Value::as_str) == Some("cancelled")
                                && astra_tools::execution_outcome::execution_was_not_started(Some(
                                    fields,
                                ))
                        })
                    }
                }),
                "deadline and caller cancellation must remain distinguishable: {results:?}"
            );
            assert_eq!(
                sem.available_permits(),
                0,
                "the other owner's permits remain held"
            );
            all_requests.extend(requests);
            all_results.extend(results);
        }
        assert!(
            arrivals.try_recv().is_err(),
            "neither cancelled batch dispatched a tool"
        );
        assert_eq!(fixture.peak.load(std::sync::atomic::Ordering::SeqCst), 0);
        fixture
            .assert_settlements(&all_requests, &all_results)
            .await;
        drop(held);
        assert_eq!(
            sem.available_permits(),
            capacity,
            "cancelled waiters leak no capacity"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn parallel_typed_failure_settles_successful_siblings_without_aborting_batch() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        std::fs::write(
            workspace.path().join("message.txt"),
            "Error: literal file content\n",
        )
        .unwrap();
        let (sem, held, capacity) = reserve_shared_tool_capacity().await;
        drop(held);
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let requests = vec![
            parallel_recall("failure", "failure-held-sibling"),
            parallel_batch_request(
                "failure",
                "failure-missing-file",
                "read_file",
                serde_json::json!({"path": "missing.txt"}),
            ),
            parallel_batch_request(
                "failure",
                "failure-successful-read",
                "read_file",
                serde_json::json!({"path": "message.txt"}),
            ),
            parallel_batch_request(
                "failure",
                "failure-sandbox-list",
                "list_dir",
                serde_json::json!({"path": "/etc"}),
            ),
            parallel_batch_request(
                "failure",
                "failure-sandbox-grep",
                "grep",
                serde_json::json!({"path": "/etc", "pattern": "evidence"}),
            ),
        ];
        let mut batch = Box::pin(host.execute_tools_batch(requests.clone()));
        let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("the async sibling must actually execute"),
                arrival = arrivals.recv() => arrival.unwrap(),
            }
        })
        .await
        .expect("real async sibling enters the proxy");
        release.send(()).unwrap();
        let results = tokio::time::timeout(std::time::Duration::from_secs(5), batch)
            .await
            .expect("failure and siblings all settle");
        assert_eq!(
            results
                .iter()
                .map(|result| result.status.as_str())
                .collect::<Vec<_>>(),
            ["completed", "failed", "completed", "rejected", "rejected"]
        );
        assert!(
            results[2].output.contains("Error: literal file content"),
            "source success wins over rendered error prose"
        );
        for rejected in &results[3..] {
            let fields = rejected.tool_result_fields.as_ref().unwrap();
            assert_eq!(fields["execution_started"], false);
            assert_eq!(fields["disposition"], "rejected");
        }
        assert!(
            !cancel.is_cancelled(),
            "one tool failure is not a batch cancellation"
        );
        assert!(host.callback_failure.is_none());
        assert_eq!(sem.available_permits(), capacity);
        fixture.assert_settlements(&requests, &results).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn bash_cwd_approval_preserves_exact_trailing_characters() {
        for suffix in [";", " ", "' ", ")", ","] {
            for command in ["pwd", "printf ran > marker"] {
                for auto in [false, true] {
                    let (fixture, _) = ParallelBatchFixture::new().await;
                    let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                    let project = base.path().join("project");
                    let cwd = base.path().join(format!("review{suffix}"));
                    std::fs::create_dir(&project).unwrap();
                    std::fs::create_dir(&cwd).unwrap();
                    let mut manager =
                        crate::cli::permission_manager::PermissionManager::with_project(
                            false, &project,
                        );
                    manager.set_mode(if auto {
                        crate::cli::permission_manager::PermissionMode::Auto
                    } else {
                        crate::cli::permission_manager::PermissionMode::Prompt
                    });
                    let (approval_tx, mut approvals) =
                        tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(4);
                    let responder = tokio::spawn(async move {
                        while let Some(request) = approvals.recv().await {
                            request
                                .response_tx
                                .send(chat_stream::ApprovalResponse::AllowOnce)
                                .unwrap();
                        }
                    });
                    let mut host = fixture.host(&project, None);
                    host.perm_manager = Some(&mut manager);
                    host.approval_request_tx = Some(approval_tx);
                    let results = host
                        .execute_tools_batch(vec![parallel_batch_request(
                            "owner",
                            "cwd",
                            "bash",
                            serde_json::json!({"command":command, "workdir":cwd}),
                        )])
                        .await;
                    assert_eq!(results[0].status, "completed", "{}", results[0].output);
                    if command == "pwd" {
                        assert_eq!(
                            results[0]
                                .output
                                .strip_suffix('\n')
                                .unwrap_or(&results[0].output),
                            cwd.to_str().unwrap()
                        );
                    } else {
                        assert_eq!(std::fs::read_to_string(cwd.join("marker")).unwrap(), "ran");
                    }
                    assert!(!project.join("marker").exists());
                    assert!(
                        host.executor
                            .resolve_checked(base.path().to_str().unwrap())
                            .is_err(),
                        "only the exact existing cwd is approved"
                    );
                    assert_eq!(host.executor.effective_project_root(), project);
                    responder.abort();
                }
            }
        }
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn bash_unapprovable_cwd_alias_never_prompts_or_grants_its_target() {
        use std::os::unix::ffi::OsStringExt;
        for non_utf8 in [false, true] {
            for auto in [false, true] {
                let (fixture, _) = ParallelBatchFixture::new().await;
                let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let project = base.path().join("project");
                std::fs::create_dir(&project).unwrap();
                let target = if non_utf8 {
                    base.path()
                        .join(std::ffi::OsString::from_vec(b"directory-\xff".to_vec()))
                } else {
                    base.path().join("ordinary")
                };
                if let Err(error) = std::fs::create_dir(&target) {
                    // Some filesystems reject non-UTF-8 names; the sensitive
                    // alias case still runs, and byte paths run where supported.
                    if non_utf8 && error.raw_os_error() == Some(libc::EILSEQ) {
                        eprintln!("non-UTF-8 filename case is unsupported by this filesystem");
                        continue;
                    }
                    panic!("cannot create test directory: {error}");
                }
                let alias = if non_utf8 {
                    base.path().join("alias")
                } else {
                    let sensitive = base.path().join(".ssh");
                    std::fs::create_dir(&sensitive).unwrap();
                    sensitive.join("alias")
                };
                std::os::unix::fs::symlink(&target, &alias).unwrap();
                let mut manager = crate::cli::permission_manager::PermissionManager::with_project(
                    false, &project,
                );
                manager.set_mode(if auto {
                    crate::cli::permission_manager::PermissionMode::Auto
                } else {
                    crate::cli::permission_manager::PermissionMode::Prompt
                });
                let (tx, mut approvals) = tokio::sync::mpsc::channel(4);
                let mut host = fixture.host(&project, None);
                host.perm_manager = Some(&mut manager);
                host.approval_request_tx = Some(tx);
                let results = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    host.execute_tools_batch(vec![parallel_batch_request(
                        "owner",
                        "unapprovable",
                        "bash",
                        serde_json::json!({"command":"pwd", "workdir":alias}),
                    )]),
                )
                .await
                .unwrap();
                assert_eq!(results[0].status, "rejected", "{}", results[0].output);
                assert!(
                    approvals.try_recv().is_err(),
                    "unapprovable paths do not prompt"
                );
                assert!(
                    !host
                        .executor
                        .sandbox_policy
                        .read()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .is_path_allowed(&target),
                    "no target grant"
                );
                assert!(
                    host.executor
                        .resolve_checked(base.path().to_str().unwrap())
                        .is_err(),
                    "no ancestor grant"
                );
                assert_eq!(
                    results[0].tool_result_fields.as_ref().unwrap()["execution_started"],
                    false
                );
            }
        }
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn parallel_sandbox_wait_preserves_channel_and_decision_causes() {
        for cause in ["deny", "deadline", "dropped", "busy", "closed"] {
            let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
            let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let project = base.path().join("project");
            let outside = base.path().join("outside");
            let next_dir = base.path().join("next-outside");
            for path in [&project, &outside, &next_dir] {
                std::fs::create_dir(path).unwrap();
            }
            let inside = project.join("inside.txt");
            let denied = outside.join("private.txt");
            let next_file = next_dir.join("next.txt");
            std::fs::write(&inside, "initial").unwrap();
            std::fs::write(&denied, "must-not-read").unwrap();
            std::fs::write(&next_file, "next-approved").unwrap();
            let link = project.join("current.txt");
            retarget_symlink(&link, &inside);
            let _held_capacity = hold_all_but_one_tool_execution_slot().await;
            let mut manager =
                crate::cli::permission_manager::PermissionManager::with_project(false, &project);
            manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
            let (tx, mut approvals) = tokio::sync::mpsc::channel(1);
            let reserved = if cause == "busy" {
                Some(tx.clone().reserve_owned().await.unwrap())
            } else {
                None
            };
            if cause == "closed" {
                approvals.close();
            }
            let mut host = fixture.host(&project, None);
            host.perm_manager = Some(&mut manager);
            host.approval_request_tx = Some(tx);
            let executor = host.executor.clone();
            let mut file_request = parallel_batch_request(
                "owner",
                "parallel-read",
                "read_file",
                serde_json::json!({"path":link}),
            );
            if cause == "deadline" {
                file_request.execution_timeout_ms = 2_000;
                file_request.execution_deadline_at =
                    tokio::time::Instant::now() + std::time::Duration::from_secs(2);
            }
            let mut execution = Box::pin(
                host.execute_tools_batch(vec![parallel_recall("owner", "memory"), file_request]),
            );
            let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! { result = &mut execution => panic!("memory must hold the execution slot: {result:?}"), arrival = arrivals.recv() => arrival.unwrap() }
            }).await.unwrap();
            retarget_symlink(&link, &denied);
            release.send(()).unwrap();
            let mut held_response = None;
            if !matches!(cause, "busy" | "closed") {
                let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! { result = &mut execution => panic!("parallel read must request approval: {result:?}"), request = approvals.recv() => request.unwrap() }
                }).await.unwrap();
                match cause {
                    "deny" => approval
                        .response_tx
                        .send(chat_stream::ApprovalResponse::Deny)
                        .unwrap(),
                    "deadline" => held_response = Some(approval.response_tx),
                    _ => drop(approval.response_tx),
                }
            }
            let results = tokio::time::timeout(std::time::Duration::from_secs(5), execution)
                .await
                .unwrap();
            drop(held_response);
            drop(reserved);
            let result = &results[1];
            assert_eq!(result.status, "rejected", "{}", result.output);
            let expected = match cause {
                "deny" => "user denied",
                "deadline" => "sandbox retry deadline expired",
                "busy" => "interactive request queue is busy",
                _ => "interactive request surface is unavailable",
            };
            assert!(
                result.output.contains(expected),
                "{cause}: {}",
                result.output
            );
            assert!(!result.output.contains("must-not-read"));
            if cause != "deny" {
                assert!(!result.output.contains("user denied"));
            }
            assert!(executor.resolve_checked(denied.to_str().unwrap()).is_err());
            let posts = fixture.callbacks.received_requests().await.unwrap();
            let body: Value = posts
                .iter()
                .map(|r| serde_json::from_slice::<Value>(&r.body).unwrap())
                .find(|body| body["request_id"] == "parallel-read")
                .unwrap();
            assert_eq!(body["output"], result.output);
            assert_eq!(body["status"], result.status);
            assert_eq!(body["tool_result_fields"]["execution_started"], false);
            if matches!(cause, "deny" | "deadline" | "dropped") {
                let mut next = Box::pin(host.execute_tools_batch(vec![parallel_batch_request(
                    "owner",
                    "parallel-next",
                    "read_file",
                    serde_json::json!({"path":next_file}),
                )]));
                let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! { result = &mut next => panic!("next call must still request approval: {result:?}"), request = approvals.recv() => request.unwrap() }
                }).await.unwrap();
                approval
                    .response_tx
                    .send(chat_stream::ApprovalResponse::AllowOnce)
                    .unwrap();
                let results = tokio::time::timeout(std::time::Duration::from_secs(5), next)
                    .await
                    .unwrap();
                assert_eq!(results[0].status, "completed", "{}", results[0].output);
                assert!(results[0].output.contains("next-approved"));
                assert!(executor.resolve_checked(denied.to_str().unwrap()).is_err());
            }
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cloud_denial_preserves_callback_and_model_facts_for_all_interface_causes() {
        for batch in [false, true] {
            for cause in ["dropped", "busy", "closed", "denied"] {
                let (fixture, _) = ParallelBatchFixture::new().await;
                let count = if batch { 2 } else { 1 };
                Mock::given(method("POST"))
                    .and(path("/approval/respond"))
                    .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
                    .expect(count)
                    .mount(&fixture.callbacks)
                    .await;
                let workspace = tempdir().unwrap();
                let mut manager = crate::cli::permission_manager::PermissionManager::with_project(
                    false,
                    workspace.path(),
                );
                manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
                let (tx, mut approvals) =
                    tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(1);
                let reserved = if cause == "busy" {
                    Some(tx.clone().reserve_owned().await.unwrap())
                } else {
                    None
                };
                if cause == "closed" {
                    approvals.close();
                }
                let mut host = fixture.host(workspace.path(), None);
                host.perm_manager = Some(&mut manager);
                host.approval_request_tx = Some(tx);
                let requests: Vec<_> = (0..count)
                    .map(
                        |i| astra_turn_core::chat_turn_sse_dispatch::EdgeApprovalRequest {
                            session_id: Some("session".into()),
                            run_id: Some("run".into()),
                            request_id: format!("unavailable-{i}"),
                            tool: "bash".into(),
                            approval_kind: astra_thin_client::ApprovalKind::Standard,
                            detail: Some(r#"{"command":"touch marker"}"#.into()),
                            display_label: None,
                        },
                    )
                    .collect();
                let consume = async {
                    if matches!(cause, "dropped" | "denied") {
                        for _ in 0..count {
                            let request = approvals.recv().await.unwrap();
                            if cause == "denied" {
                                request
                                    .response_tx
                                    .send(chat_stream::ApprovalResponse::Deny)
                                    .unwrap();
                            } else {
                                drop(request.response_tx);
                            }
                        }
                    }
                };
                let resolve = async {
                    if batch {
                        host.resolve_approvals_batch(&requests, Some("session"), Some("run"))
                            .await
                    } else {
                        vec![
                            host.resolve_approval(
                                &requests[0].request_id,
                                "bash",
                                astra_thin_client::ApprovalKind::Standard,
                                Some("session"),
                                Some("run"),
                                requests[0].detail.as_deref(),
                                None,
                            )
                            .await,
                        ]
                    }
                };
                let (results, ()) =
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        tokio::join!(resolve, consume)
                    })
                    .await
                    .unwrap();
                drop(reserved);
                assert_eq!(results.len(), count as usize);
                assert!(!host.edge_stop.admission.is_cancelled());
                assert!(host.callback_failure.is_none());
                assert!(host.cloud_pre_approved.is_empty());
                let posts = fixture.callbacks.received_requests().await.unwrap();
                assert_eq!(posts.len(), count as usize);
                for (request, result) in requests.iter().zip(results) {
                    assert_eq!(result.decision, "deny");
                    let expected_reason = match cause {
                        "busy" => Some("Approval unavailable: interactive request queue is busy"),
                        "denied" => None,
                        _ => {
                            Some("Approval unavailable: interactive request surface is unavailable")
                        }
                    };
                    assert_eq!(result.reason.as_deref(), expected_reason);
                    let body: Value = posts
                        .iter()
                        .map(|r| serde_json::from_slice::<Value>(&r.body).unwrap())
                        .find(|body| body["request_id"] == request.request_id)
                        .unwrap();
                    assert_eq!(body["decision"], "deny");
                    assert_eq!(body["reason"].as_str(), expected_reason);
                    assert_eq!(body["session_id"], "session");
                    assert_eq!(body["run_id"], "run");
                    use astra_turn_core::cloud::tool_delivery::{
                        CloudApprovalResult, approval_denial_delivery, parse_cloud_approval_outcome,
                    };
                    let CloudApprovalResult::Denied { reason } =
                        parse_cloud_approval_outcome(Some(&body))
                    else {
                        panic!("callback must retain its denied decision")
                    };
                    let call = serde_json::json!({"id": request.request_id, "function":{"name":"bash","arguments":request.detail}});
                    let delivered = approval_denial_delivery(&call, reason.as_deref());
                    let model: Value = serde_json::from_str(
                        delivered.tool_messages[0]["content"].as_str().unwrap(),
                    )
                    .unwrap();
                    assert_eq!(model["error"], "approval_denied");
                    assert_eq!(
                        model["reason"].as_str(),
                        Some(expected_reason.unwrap_or_default())
                    );
                    let directive = model["directive"].as_str().unwrap();
                    assert!(directive.contains("Approval was denied"));
                    assert!(directive.contains("NOT executed"));
                    assert!(!directive.contains("User feedback"));
                    assert!(!directive.contains("The user"));
                    assert!(!directive.contains("Do NOT retry"));
                    assert_eq!(
                        delivered.tool_results[0]
                            .tool_result_fields
                            .as_ref()
                            .unwrap()["execution_started"],
                        false
                    );
                }
                assert!(!workspace.path().join("marker").exists());
            }
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn sandbox_call_denial_or_interrupted_wait_does_not_deny_the_session() {
        // Bash is serialized by the canonical tool policy.
        for expired in [false, true] {
            let (fixture, _) = ParallelBatchFixture::new().await;
            let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let project = base.path().join("project");
            let first = base.path().join("first");
            let second = base.path().join("second");
            for path in [&project, &first, &second] {
                std::fs::create_dir(path).unwrap();
            }
            let mut manager =
                crate::cli::permission_manager::PermissionManager::with_project(false, &project);
            manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
            let (tx, mut approvals) = tokio::sync::mpsc::channel(4);
            let mut host = fixture.host(&project, None);
            host.perm_manager = Some(&mut manager);
            host.approval_request_tx = Some(tx);
            let mut request = parallel_batch_request(
                "owner",
                "first-denied",
                "bash",
                serde_json::json!({"command":"pwd", "workdir":first}),
            );
            if expired {
                request.execution_timeout_ms = 2_000;
                request.execution_deadline_at =
                    tokio::time::Instant::now() + std::time::Duration::from_secs(2);
                request.command_timeout_cap_ms = Some(2_000);
            }
            let requests = vec![request];
            let mut execution = Box::pin(host.execute_tools_batch(requests));
            let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! { result = &mut execution => panic!("expected first prompt: {result:?}"), request = approvals.recv() => request.unwrap() }
            }).await.unwrap();
            let mut held = Some(approval.response_tx);
            if !expired {
                held.take()
                    .unwrap()
                    .send(chat_stream::ApprovalResponse::Deny)
                    .unwrap();
            }
            let results = tokio::time::timeout(std::time::Duration::from_secs(5), execution)
                .await
                .unwrap();
            drop(held);
            assert_ne!(results[0].status, "completed");
            if !expired {
                assert!(
                    results[0].output.contains("user denied"),
                    "{}",
                    results[0].output
                );
            }
            let callbacks = fixture.callbacks.received_requests().await.unwrap();
            let body: Value = callbacks
                .iter()
                .map(|r| serde_json::from_slice::<Value>(&r.body).unwrap())
                .find(|body| body["request_id"] == "first-denied")
                .unwrap();
            assert_eq!(body["output"], results[0].output);
            assert_eq!(body["status"], results[0].status);

            if expired {
                assert!(
                    !results[0].output.contains("user denied"),
                    "{}",
                    results[0].output
                );
            }
            assert!(
                host.executor
                    .resolve_checked(first.to_str().unwrap())
                    .is_err()
            );
            let mut next = Box::pin(host.execute_tools_batch(vec![parallel_batch_request(
                "owner",
                "next-allowed",
                "bash",
                serde_json::json!({"command":"pwd", "workdir":second}),
            )]));
            let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! { result = &mut next => panic!("a previous per-call denial must not deny this request: {result:?}"), request = approvals.recv() => request.unwrap() }
            }).await.unwrap();
            approval
                .response_tx
                .send(chat_stream::ApprovalResponse::AllowOnce)
                .unwrap();
            let results = tokio::time::timeout(std::time::Duration::from_secs(5), next)
                .await
                .unwrap();
            assert_eq!(results[0].status, "completed", "{}", results[0].output);
            assert_eq!(
                results[0]
                    .output
                    .strip_suffix('\n')
                    .unwrap_or(&results[0].output),
                second.to_str().unwrap()
            );
            assert!(
                host.executor
                    .resolve_checked(first.to_str().unwrap())
                    .is_err()
            );
        }
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn bash_approval_rejects_replaced_or_vanished_directory_before_remembering_it() {
        for replacement in ["symlink", "directory", "missing"] {
            let (fixture, _) = ParallelBatchFixture::new().await;
            let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let project = base.path().join("project");
            let approved = base.path().join("approved");
            let other = base.path().join("other");
            for path in [&project, &approved, &other] {
                std::fs::create_dir(path).unwrap();
            }
            std::fs::write(approved.join("note"), "original-must-not-run").unwrap();
            std::fs::write(other.join("note"), "replacement-must-not-run").unwrap();
            let mut manager =
                crate::cli::permission_manager::PermissionManager::with_project(false, &project);
            manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
            let (tx, mut approvals) = tokio::sync::mpsc::channel(4);
            let mut host = fixture.host(&project, None);
            let executor = host.executor.clone();
            host.perm_manager = Some(&mut manager);
            host.approval_request_tx = Some(tx);
            let requests = vec![parallel_batch_request(
                "owner",
                "replace",
                "bash",
                serde_json::json!({"command":"cat note", "workdir":approved}),
            )];
            let mut batch = Box::pin(host.execute_tools_batch(requests));
            let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! { result = &mut batch => panic!("expected prompt: {result:?}"), request = approvals.recv() => request.unwrap() }
            }).await.unwrap();
            std::fs::rename(&approved, base.path().join("original")).unwrap();
            match replacement {
                "symlink" => std::os::unix::fs::symlink(&other, &approved).unwrap(),
                "directory" => {
                    std::fs::create_dir(&approved).unwrap();
                    std::fs::write(approved.join("note"), "replacement-must-not-run").unwrap();
                }
                _ => {}
            }
            approval
                .response_tx
                .send(chat_stream::ApprovalResponse::AlwaysAllow)
                .unwrap();
            let results = tokio::time::timeout(std::time::Duration::from_secs(5), batch)
                .await
                .unwrap();
            assert_eq!(results[0].status, "rejected", "{}", results[0].output);
            assert!(!results[0].output.contains("must-not-run"));
            assert_eq!(
                results[0].tool_result_fields.as_ref().unwrap()["execution_started"],
                false
            );
            for path in [&approved, &other, base.path()] {
                assert!(
                    executor.resolve_checked(path.to_str().unwrap()).is_err(),
                    "no failed scope or parent grant: {path:?}"
                );
            }
            drop(host);
            assert!(!matches!(
                manager.check_nonblocking(
                    "sandbox_expand:bash",
                    &serde_json::json!({"directory":other})
                ),
                crate::cli::permission_manager::GateOutcome::Allow
            ));
            let callbacks = fixture.callbacks.received_requests().await.unwrap();
            let body: Value = callbacks
                .iter()
                .map(|r| serde_json::from_slice::<Value>(&r.body).unwrap())
                .find(|body| body["request_id"] == "replace")
                .unwrap();
            assert_eq!(body["status"], "rejected");
            assert_eq!(body["tool_result_fields"]["status"], "rejected");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bash_missing_target_approval_does_not_follow_a_retargeted_symlink() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let project = base.path().join("project");
        let first = base.path().join("first");
        let second = base.path().join("second");
        for path in [&project, &first, &second] {
            std::fs::create_dir(path).unwrap();
        }
        std::fs::write(second.join("new.txt"), "must-not-read-after-retarget").unwrap();
        let link = project.join("link");
        std::os::unix::fs::symlink(&first, &link).unwrap();
        let mut manager =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
        let (approval_tx, mut approvals) = tokio::sync::mpsc::channel(4);
        let mut host = fixture.host(&project, None);
        let executor = host.executor.clone();
        host.perm_manager = Some(&mut manager);
        host.approval_request_tx = Some(approval_tx);
        let mut batch = Box::pin(host.execute_tools_batch(vec![parallel_batch_request(
            "owner",
            "missing",
            "bash",
            serde_json::json!({"command":"cat link/new.txt"}),
        )]));
        let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                result = &mut batch => panic!("missing external target must request approval: {result:?}"),
                request = approvals.recv() => request.unwrap(),
            }
        }).await.unwrap();
        retarget_symlink(&link, &second);
        approval
            .response_tx
            .send(chat_stream::ApprovalResponse::AllowOnce)
            .unwrap();
        let results = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                results = &mut batch => results,
                request = approvals.recv() => {
                    request.unwrap().response_tx.send(chat_stream::ApprovalResponse::Deny).unwrap();
                    batch.await
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(results[0].status, "rejected", "{}", results[0].output);
        assert!(!results[0].output.contains("must-not-read-after-retarget"));
        assert!(executor.resolve_checked(first.to_str().unwrap()).is_ok());
        assert!(executor.resolve_checked(second.to_str().unwrap()).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bash_operand_approval_does_not_expand_an_already_authorized_cwd() {
        for parallel in [false, true] {
            for auto in [false, true] {
                let (fixture, _) = ParallelBatchFixture::new().await;
                let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let project = base.path().join("project");
                let cwd = base.path().join("allowed's checkout");
                let denied = base.path().join("denied's checkout");
                for path in [&project, &cwd, &denied] {
                    std::fs::create_dir(path).unwrap();
                }
                let target = denied.join("input");
                std::fs::write(&target, "authorized-after-approval").unwrap();
                std::os::unix::fs::symlink(&target, cwd.join("link")).unwrap();
                let mut manager = crate::cli::permission_manager::PermissionManager::with_project(
                    false, &project,
                );
                manager.set_mode(if auto {
                    crate::cli::permission_manager::PermissionMode::Auto
                } else {
                    crate::cli::permission_manager::PermissionMode::Prompt
                });
                let mut host = fixture.host(&project, None);
                host.executor.expand_sandbox_path(cwd.clone()).unwrap();
                host.perm_manager = Some(&mut manager);
                let request = parallel_batch_request(
                    "owner",
                    "operand",
                    "bash",
                    serde_json::json!({"command":"cat link", "workdir":cwd}),
                );
                let results = if parallel {
                    host.execute_tools_batch(vec![
                        request,
                        parallel_batch_request(
                            "owner",
                            "sibling",
                            "list_dir",
                            serde_json::json!({}),
                        ),
                    ])
                    .await
                } else {
                    host.execute_tools_batch(vec![request]).await
                };
                let result = &results[0];
                if auto {
                    assert_eq!(result.status, "completed", "{}", result.output);
                    assert!(result.output.contains("authorized-after-approval"));
                    assert!(
                        host.executor
                            .resolve_checked(target.to_str().unwrap())
                            .is_ok()
                    );
                    assert!(
                        host.executor
                            .resolve_checked(base.path().to_str().unwrap())
                            .is_err(),
                        "do not approve the common parent"
                    );
                } else {
                    assert_eq!(result.status, "rejected", "{}", result.output);
                    assert_eq!(
                        result.tool_result_fields.as_ref().unwrap()["status"],
                        "rejected"
                    );
                    assert!(!result.output.contains("authorized-after-approval"));
                    assert!(
                        host.executor
                            .resolve_checked(target.to_str().unwrap())
                            .is_err()
                    );
                }
                let callbacks = fixture.callbacks.received_requests().await.unwrap();
                let body: Value = callbacks
                    .iter()
                    .map(|request| serde_json::from_slice::<Value>(&request.body).unwrap())
                    .find(|body| body["request_id"] == "operand")
                    .unwrap();
                assert_eq!(body["status"], result.status);
                if !auto {
                    assert_eq!(body["tool_result_fields"]["status"], body["status"]);
                }
            }
        }
    }

    #[tokio::test]
    async fn parallel_batch_preflights_external_paths_in_auto_mode() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let base = tempfile::tempdir_in(std::env::current_dir().expect("cwd")).expect("tempdir");
        let project = base.path().join("project");
        let external = base.path().join("external");
        std::fs::create_dir(&project).expect("project");
        std::fs::create_dir(&external).expect("external");
        let first = external.join("one.txt");
        let second = external.join("two.txt");
        std::fs::write(&first, "one\n").expect("first");
        std::fs::write(&second, "two\n").expect("second");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(&project));

        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let incremental =
            std::sync::Arc::new(astra_turn_core::turn_event_sink::IncrementalTurnState::default());
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        pm.set_mode(crate::cli::permission_manager::PermissionMode::Auto);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut pm),
                cancel_token: None,
                stream_event_tx: Some(tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: Some(incremental.clone()),
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        host.on_accum_update(&ChatTurnSseAccum {
            run_id: Some("test-run".into()),
            ..Default::default()
        });
        while rx.try_recv().is_ok() {}
        let results = host
            .execute_tools_batch(vec![
                ToolBatchRequest {
                    work_attribution: None,
                    admitted_skill_names: None,
                    session_id: "test-session".to_string(),
                    run_id: "test-run".to_string(),
                    turn_chain_id: "test-chain".to_string(),
                    request_id: "pf-1".to_string(),
                    read_only_execution: false,
                    execution_timeout_ms: 300_000,
                    command_timeout_cap_ms: None,
                    execution_deadline_unix_ms: 4_102_444_800_000,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_millis(300_000),
                    tool: "read_file".to_string(),
                    args: serde_json::json!({"path": first.to_string_lossy()}),
                },
                ToolBatchRequest {
                    work_attribution: None,
                    admitted_skill_names: None,
                    session_id: "test-session".to_string(),
                    run_id: "child-run".to_string(),
                    turn_chain_id: "test-chain".to_string(),
                    request_id: "pf-2".to_string(),
                    read_only_execution: false,
                    execution_timeout_ms: 300_000,
                    command_timeout_cap_ms: None,
                    execution_deadline_unix_ms: 4_102_444_800_000,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_millis(300_000),
                    tool: "read_file".to_string(),
                    args: serde_json::json!({"path": second.to_string_lossy()}),
                },
            ])
            .await;

        assert_eq!(results.len(), 2);
        for result in &results {
            let scoped = scoped_test_result(&host, result);
            host.on_tool_result(&scoped);
        }
        assert_eq!(incremental.snapshot().tool_call_records.len(), 1);
        assert_eq!(
            incremental.snapshot().tool_call_records[0]
                .tool_call_id
                .as_deref(),
            Some("pf-1")
        );
        assert!(results.iter().all(|result| result.status == "completed"));
        assert!(results[0].output.contains("one"), "{}", results[0].output);
        assert!(results[1].output.contains("two"), "{}", results[1].output);
        assert!(results.iter().all(|result| {
            !result
                .output
                .contains(crate::sandbox_retry::SANDBOX_DENIED_PREFIX)
        }));
        let mut foreground = Vec::new();
        while let Ok(event) = rx.try_recv() {
            match event {
                chat_stream::StreamEvent::ToolStarted { tool_use_id, .. }
                | chat_stream::StreamEvent::ToolCompleted { tool_use_id, .. } => {
                    foreground.push(tool_use_id)
                }
                other => panic!("unexpected callback presentation: {other:?}"),
            }
        }
        assert_eq!(
            foreground,
            ["pf-1", "pf-1"],
            "parallel child callback must not be foreground"
        );
        for (request_id, run_id, expected_ui) in [
            ("serial-root", "test-run", 2),
            ("serial-child", "child-run", 0),
        ] {
            let results = host
                .execute_tools_batch(vec![ToolBatchRequest {
                    work_attribution: None,
                    admitted_skill_names: None,
                    session_id: "test-session".into(),
                    run_id: run_id.into(),
                    turn_chain_id: "test-chain".into(),
                    request_id: request_id.into(),
                    read_only_execution: false,
                    execution_timeout_ms: 300_000,
                    command_timeout_cap_ms: None,
                    execution_deadline_unix_ms: 4_102_444_800_000,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_millis(300_000),
                    tool: "list_dir".into(),
                    args: serde_json::json!({"path": project}),
                }])
                .await;
            assert_eq!(results[0].status, "completed");
            let scoped = scoped_test_result(&host, &results[0]);
            host.on_tool_result(&scoped);
            if request_id == "serial-root" {
                std::fs::write(project.join("fresh-child-view"), "new").unwrap();
            } else {
                assert!(
                    results[0].output.contains("fresh-child-view"),
                    "a distinct child request must observe current workspace contents"
                );
            }
            let mut count = 0;
            while let Ok(event) = rx.try_recv() {
                match event {
                    chat_stream::StreamEvent::ToolStarted { tool_use_id, .. }
                    | chat_stream::StreamEvent::ToolCompleted { tool_use_id, .. } => {
                        assert_eq!(tool_use_id, request_id);
                        count += 1;
                    }
                    other => panic!("unexpected callback presentation: {other:?}"),
                }
            }
            assert_eq!(
                count, expected_ui,
                "serial presentation follows exact accepted owner"
            );
        }
        let rejected = host
            .execute_tools_batch(vec![ToolBatchRequest {
                work_attribution: None,
                admitted_skill_names: None,
                session_id: "test-session".into(),
                run_id: "child-run".into(),
                turn_chain_id: "test-chain".into(),
                request_id: "child-synthetic".into(),
                read_only_execution: false,
                execution_timeout_ms: 300_000,
                command_timeout_cap_ms: None,
                execution_deadline_unix_ms: 4_102_444_800_000,
                execution_deadline_at: tokio::time::Instant::now()
                    + std::time::Duration::from_millis(300_000),
                tool: "read_file".into(),
                args: serde_json::json!({"path": first, "transaction_id": 1}),
            }])
            .await;
        assert_eq!(rejected[0].status, "rejected");
        assert!(
            !astra_turn_core::headless_tool_journal::journal_record_edge_tool_result(&rejected[0])
                .was_executed()
        );
        let scoped = scoped_test_result(&host, &rejected[0]);
        host.on_tool_result(&scoped);
        assert_eq!(incremental.snapshot().tool_call_records.len(), 2);
        assert!(
            rx.try_recv().is_err(),
            "child synthetic rejection stays out of root UI"
        );
        assert!(!host.callback_tool_belongs_to_foreground("unknown-request"));
        let mut callbacks: Vec<(String, String)> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                (
                    body["request_id"].as_str().unwrap().to_owned(),
                    body["run_id"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        callbacks.sort();
        assert_eq!(
            callbacks,
            vec![
                ("child-synthetic".into(), "child-run".into()),
                ("pf-1".into(), "test-run".into()),
                ("pf-2".into(), "child-run".into()),
                ("serial-child".into(), "child-run".into()),
                ("serial-root".into(), "test-run".into()),
            ],
            "UI filtering must not lose or reattribute callback settlement"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn expired_server_deadline_posts_rejected_callback_without_executing_tool() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let target = temp.path().join("must-not-read.txt");
        let captures = tempdir().expect("task capture directory");
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(temp.path()).with_background_tasks(
                crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
                    captures.path().to_path_buf(),
                ),
            ),
        );
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        host.tool_result_identities.insert(
            "expired-1".to_string(),
            ToolResultIdentity {
                work_attribution: None,
                session_id: "test-session".to_string(),
                run_id: "test-run".to_string(),
                turn_chain_id: "test-chain".to_string(),
                request_id: "expired-1".to_string(),
                execution_deadline_unix_ms: 1,
                execution_deadline_at: tokio::time::Instant::now(),
            },
        );

        let results = host
            .execute_tools_batch(vec![ToolBatchRequest {
                work_attribution: None,
                admitted_skill_names: None,
                session_id: "test-session".to_string(),
                run_id: "test-run".to_string(),
                turn_chain_id: "test-chain".to_string(),
                request_id: "expired-1".to_string(),
                read_only_execution: false,
                execution_timeout_ms: 300_000,
                command_timeout_cap_ms: None,
                execution_deadline_unix_ms: 1,
                execution_deadline_at: tokio::time::Instant::now()
                    + std::time::Duration::from_millis(0),
                tool: "read_file".to_string(),
                args: serde_json::json!({"path": target}),
            }])
            .await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, "rejected");
        assert!(results[0].output.contains("deadline expired"));
        assert!(
            !target.exists(),
            "expired request must not execute its tool"
        );
        let requests = server.received_requests().await.expect("requests");
        assert_eq!(
            requests.len(),
            1,
            "deadline result must settle the server ledger"
        );
        let callback: serde_json::Value =
            serde_json::from_slice(&requests[0].body).expect("json callback");
        assert_eq!(callback["request_id"], "expired-1");
        assert_eq!(callback["status"], "rejected");
        assert_eq!(callback["tool_result_fields"]["disposition"], "rejected");
        assert_eq!(callback["tool_result_fields"]["execution_started"], false);
        assert!(
            !astra_turn_core::headless_tool_journal::journal_record_edge_tool_result(&results[0])
                .was_executed()
        );
        // A tightened identity deadline is the authority even when the
        // incoming request still advertises a later delivery window.
        let deadline = tokio::time::Instant::now();
        let unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 60_000;
        host.tool_result_identities.insert(
            "observation-1".into(),
            ToolResultIdentity {
                work_attribution: None,
                session_id: "test-session".into(),
                run_id: "test-run".into(),
                turn_chain_id: "test-chain".into(),
                request_id: "observation-1".into(),
                execution_deadline_unix_ms: unix_ms,
                execution_deadline_at: deadline + std::time::Duration::from_secs(2),
            },
        );
        let results = host.execute_tools_batch(vec![ToolBatchRequest {
            work_attribution: None, admitted_skill_names: None,
            session_id: "test-session".into(), run_id: "test-run".into(),
            turn_chain_id: "test-chain".into(), request_id: "observation-1".into(),
            read_only_execution: true, execution_timeout_ms: 60_000,
            command_timeout_cap_ms: Some(300_000), execution_deadline_unix_ms: unix_ms,
            execution_deadline_at: deadline + std::time::Duration::from_secs(60),
            tool: "task_output".into(),
            args: serde_json::json!({"task_id":"unknown-task","block":true,"timeout_ms":300_000}),
        }]).await;
        assert_eq!(results.len(), 1);
        let fields = results[0].tool_result_fields.as_ref().unwrap();
        assert_eq!(fields["error_kind"], "tool_timeout");
        assert_eq!(fields["execution_started"], false);
        assert_eq!(fields["stage"], "observation");
        assert!(deadline.elapsed() < std::time::Duration::from_secs(1));
    }

    #[tokio::test]
    async fn callback_wait_status_can_be_sent_after_a_full_channel_drains() {
        let (status_tx, mut status_rx) = tokio::sync::mpsc::channel(1);
        status_tx
            .try_send(chat_stream::StreamEvent::StatusLine("busy".into()))
            .unwrap();
        let target = super::EdgeCallbackTarget {
            api: astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap(),
            token: "token".into(),
            executor_id: "edge".into(),
            owner: None,
            cancel: None,
            status_tx: Some(status_tx),
            status_reported: Some(std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
                false,
            ))),
        };
        target.report_wait_status();
        assert!(
            matches!(status_rx.try_recv(), Ok(chat_stream::StreamEvent::StatusLine(line)) if line == "busy")
        );
        target.report_wait_status();
        target.report_wait_status();
        assert!(
            matches!(status_rx.try_recv(), Ok(chat_stream::StreamEvent::StatusLine(line)) if line.contains("Waiting for the server"))
        );
        assert!(status_rx.try_recv().is_err());
    }

    async fn check_stalled_batch_callback(slow_id: &'static str) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                if matches!(slow_id, "both" | "auth_and_denied" | "conflict_and_denied")
                    || body["request_id"] == slow_id
                {
                    let response = if slow_id == "auth_and_denied"
                        && body["request_id"] == "callback-1"
                    {
                        ResponseTemplate::new(401).set_body_string("authentication rejected")
                    } else if slow_id == "conflict_and_denied" && body["request_id"] == "callback-2"
                    {
                        ResponseTemplate::new(409).set_body_json(serde_json::json!({
                            "error_code": astra_thin_client::EDGE_CALLBACK_PAYLOAD_CONFLICT_CODE,
                            "detail": "Rejected Bearer synthetic-secret-1234567890",
                        }))
                    } else {
                        ResponseTemplate::new(403).set_body_string("callback denied")
                    };
                    response.set_delay(std::time::Duration::from_millis(2_250))
                } else {
                    ResponseTemplate::new(200)
                }
            })
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        std::fs::write(temp.path().join("one.txt"), "one").unwrap();
        std::fs::write(temp.path().join("two.txt"), "two").unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let (status_tx, mut status_rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: Some(&cancel),
                stream_event_tx: Some(status_tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let results = host
            .execute_tools_batch(vec![
                ToolBatchRequest {
                    work_attribution: None,
                    admitted_skill_names: None,
                    session_id: "test-session".into(),
                    run_id: "test-run".into(),
                    turn_chain_id: "test-chain".into(),
                    request_id: "callback-1".into(),
                    read_only_execution: false,
                    execution_timeout_ms: 300_000,
                    command_timeout_cap_ms: None,
                    execution_deadline_unix_ms: 4_102_444_800_000,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_millis(300_000),
                    tool: "read_file".into(),
                    args: serde_json::json!({"path": "one.txt"}),
                },
                ToolBatchRequest {
                    work_attribution: None,
                    admitted_skill_names: None,
                    session_id: "test-session".into(),
                    run_id: "test-run".into(),
                    turn_chain_id: "test-chain".into(),
                    request_id: "callback-2".into(),
                    read_only_execution: false,
                    execution_timeout_ms: 500,
                    command_timeout_cap_ms: None,
                    execution_deadline_unix_ms: 4_102_444_800_000,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_millis(500),
                    tool: "read_file".into(),
                    args: serde_json::json!({"path": "two.txt"}),
                },
            ])
            .await;

        assert_eq!(results.len(), 2, "tool results remain locally observable");
        assert!(results.iter().all(|result| result.status == "completed"));
        let mut waiting_statuses = 0;
        while let Ok(event) = status_rx.try_recv() {
            if matches!(event, chat_stream::StreamEvent::StatusLine(ref text)
                if text == "Waiting for the server to confirm the tool result…")
            {
                waiting_statuses += 1;
            }
        }
        assert_eq!(waiting_statuses, 1, "a stalled callback reports one wait");
        let failure = host
            .callback_failure
            .as_ref()
            .expect("callback failure is retained");
        if matches!(slow_id, "both" | "auth_and_denied" | "conflict_and_denied") {
            assert!(failure.message.contains("callback-1"));
            assert!(failure.message.contains("callback-2"));
            assert!(!failure.message.contains("reported success"));
        } else {
            assert!(
                failure
                    .message
                    .starts_with("Read reported success on this device.")
            );
            assert!(failure.message.contains(slow_id));
        }
        if slow_id == "auth_and_denied" {
            assert!(host.auth_failure);
            assert_eq!(failure.kind, astra_core::ErrorKind::Auth);
        }
        if slow_id == "conflict_and_denied" {
            assert_eq!(failure.kind, astra_core::ErrorKind::ContractViolation);
            assert!(!failure.message.contains("synthetic-secret-1234567890"));
            assert!(failure.message.contains("[REDACTED"));
        }
        assert_eq!(host.callback_failure_run_id.as_deref(), Some("test-run"));
        assert!(cancel.is_cancelled());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            2,
            "each executed result gets a delivery attempt"
        );
        assert!(requests.iter().any(|request| {
            serde_json::from_slice::<Value>(&request.body).unwrap()["request_id"] == "callback-1"
        }));
        assert!(requests.iter().any(|request| {
            serde_json::from_slice::<Value>(&request.body).unwrap()["request_id"] == "callback-2"
        }));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn tool_batch_delivers_sibling_while_callback_is_stalled() {
        for slow_id in [
            "callback-1",
            "callback-2",
            "both",
            "auth_and_denied",
            "conflict_and_denied",
        ] {
            check_stalled_batch_callback(slow_id).await;
        }
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn changed_owner_does_not_expand_sandbox_for_a_pending_retry() {
        let _creds_guard = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "test",
            Some("user-id-1"),
        )
        .unwrap();
        let mut creds = CredentialsFile {
            current_profile: Some("test".into()),
            ..Default::default()
        };
        creds.profiles.insert(
            "test".into(),
            Profile {
                account_id: Some("user-id-1".into()),
                access_token: Some("tok".into()),
                refresh_token: Some("refresh-token".into()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let owner = crate::cli::session::session_runtime::capture_admitted_auth_owner(
            &fixture.api,
            Some("test"),
            "tok",
        )
        .await
        .expect("original owner");
        let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let project = base.path().join("project");
        let outside = base.path().join("outside");
        std::fs::create_dir(&project).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let outside_target = outside.join("private.txt");
        let inside_target = project.join("inside.txt");
        std::fs::write(&outside_target, "must not be read").unwrap();
        std::fs::write(&inside_target, "initially allowed").unwrap();
        let target = project.join("current.txt");
        retarget_symlink(&target, &inside_target);
        let _held_capacity = hold_all_but_one_tool_execution_slot().await;
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        pm.set_mode(crate::cli::permission_manager::PermissionMode::Auto);
        let mut host = fixture.host(&project, None);
        host.perm_manager = Some(&mut pm);
        host.owner_auth_snapshot = Some(owner);
        let executor = host.executor.clone();
        let requests = vec![
            parallel_recall("second", "held-memory"),
            parallel_batch_request(
                "first",
                "denied-read",
                "read_file",
                serde_json::json!({"path": &target}),
            ),
        ];
        let mut batch = Box::pin(host.execute_tools_batch(requests));
        let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("memory sibling must remain active"),
                arrival = arrivals.recv() => arrival.unwrap(),
            }
        })
        .await
        .unwrap();
        retarget_symlink(&target, &outside_target);
        assert!(executor.resolve_checked(&target.to_string_lossy()).is_err());
        crate::cli::cli_config::cli_utils::replace_profile_auth(|| {
            creds.profiles.get_mut("test").unwrap().access_token = Some("other-token".into());
            save_credentials(&creds).map_err(|error| error.to_string())?;
            Ok("test".into())
        })
        .unwrap();
        release.send(()).unwrap();
        let results = batch.await;
        assert_eq!(
            results
                .iter()
                .find(|result| result.request_id == "denied-read")
                .unwrap()
                .status,
            "rejected"
        );
        assert!(executor.resolve_checked(&target.to_string_lossy()).is_err());
        assert!(
            fixture
                .callbacks
                .received_requests()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn callback_deadline_is_not_extended_by_repeated_admission() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let mut host = fixture.host(workspace.path(), None);
        let received = tokio::time::Instant::now();
        let mut request =
            parallel_batch_request("owner", "clock-skew", "read_file", serde_json::json!({}));
        request.execution_timeout_ms = 500;
        request.execution_deadline_unix_ms = u64::MAX;
        request.execution_deadline_at = received + std::time::Duration::from_millis(500);
        host.register_tool_result_identity(&request).unwrap();
        let deadline = host.tool_result_delivery_deadline(&request.request_id);
        assert_eq!(
            deadline,
            received + std::time::Duration::from_millis(10_500)
        );
        tokio::time::advance(std::time::Duration::from_millis(200)).await;
        let mut replay = request.clone();
        replay.execution_deadline_at =
            tokio::time::Instant::now() + std::time::Duration::from_millis(500);
        host.register_tool_result_identity(&replay).unwrap();
        assert_eq!(
            host.tool_result_delivery_deadline(&request.request_id),
            deadline
        );
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        assert_eq!(
            host.tool_result_delivery_deadline(&request.request_id),
            tokio::time::Instant::now() + astra_turn_core::edge_ledger::TOOL_RESULT_DELIVERY_GRACE,
            "late delivery retains the existing bounded grace",
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn callback_failure_is_reported_and_stops_only_waiting_tools() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        fixture.callbacks.reset().await;
        let rejected = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let rejected_callback = rejected.clone();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                if body["request_id"].as_str() == Some(rejected_callback.lock().unwrap().as_str()) {
                    ResponseTemplate::new(403)
                } else {
                    ResponseTemplate::new(200)
                }
            })
            .mount(&fixture.callbacks)
            .await;
        let sem = astra_turn_core::parallel_tool_exec::shared_tool_semaphore();
        let capacity = astra_turn_core::parallel_tool_exec::max_concurrent_tool_executions();
        assert!(capacity >= 2);
        let _held = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sem.acquire_many_owned(u32::try_from(capacity - 2).unwrap()),
        )
        .await
        .unwrap()
        .unwrap();
        let workspace = tempdir().unwrap();
        let (tx, mut events) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        host.stream_event_tx = Some(tx);
        let requests = ["one", "two", "three", "four"]
            .into_iter()
            .map(|id| parallel_recall("owner", id))
            .collect();
        let mut batch = Box::pin(host.execute_tools_batch(requests));
        let mut started = Vec::new();
        let mut releases = Vec::new();
        for _ in 0..2 {
            let (query, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    _ = &mut batch => panic!("two tools must start"),
                    arrival = arrivals.recv() => arrival.unwrap(),
                }
            })
            .await
            .unwrap();
            started.push(query);
            releases.push(release);
        }
        *rejected.lock().unwrap() = started[0].clone();
        releases.remove(0).send(()).unwrap();
        let warning = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    _ = &mut batch => panic!("the other started tool must remain owned"),
                    event = events.recv() => {
                        if let Some(chat_stream::StreamEvent::SystemWarning(message)) = event {
                            break message;
                        }
                    }
                }
            }
        })
        .await
        .expect("callback failure must be observed while another tool runs");
        assert!(warning.contains("Finishing work"), "{warning}");
        assert!(
            !cancel.is_cancelled(),
            "started work retains its physical owner"
        );
        releases.remove(0).send(()).unwrap();
        let results = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    results = &mut batch => break results,
                    Some((query, release)) = arrivals.recv() => {
                        started.push(query);
                        let _ = release.send(());
                    }
                }
            }
        })
        .await
        .expect("started work and rejection callbacks must settle");
        drop(batch);
        for id in &started {
            assert_eq!(
                results
                    .iter()
                    .find(|result| &result.request_id == id)
                    .unwrap()
                    .status,
                "completed"
            );
        }
        assert!(
            host.callback_failure
                .as_ref()
                .unwrap()
                .message
                .contains(&started[0])
        );
        assert!(
            cancel.is_cancelled(),
            "physical stream stops only after settlement"
        );
        assert!(
            started.len() <= 3,
            "queued work started after the failure: {started:?}"
        );
        assert!(
            results.iter().any(|result| {
                result
                    .tool_result_fields
                    .as_ref()
                    .and_then(|fields| fields.get("execution_started"))
                    .and_then(Value::as_bool)
                    == Some(false)
            }),
            "queued work must retain an explicit not-started fact: {results:?}"
        );
        assert_eq!(
            fixture.callbacks.received_requests().await.unwrap().len(),
            4
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn closed_edge_admission_stops_only_unstarted_tools_and_preserves_callbacks() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let _held_capacity = hold_all_but_one_tool_execution_slot().await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let (observer, edge) = host.split();
        let requests: Vec<_> = ["one", "two"].map(|id| parallel_recall("owner", id)).into();
        let mut batch = Box::pin(edge.execute_tools_batch(requests.clone()));
        let (started, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("the active tool must still hold its execution slot"),
                arrival = arrivals.recv() => arrival.unwrap(),
            }
        })
        .await
        .expect("first tool reaches its executor");
        observer.on_edge_admission_closed();
        assert!(!cancel.is_cancelled());
        release.send(()).unwrap();
        let results = tokio::time::timeout(std::time::Duration::from_secs(5), batch)
            .await
            .expect("both callbacks settle");
        fixture.assert_settlements(&requests, &results).await;
        for result in &results {
            if result.request_id == started {
                assert_eq!(result.status, "completed");
            } else {
                assert_eq!(
                    result.tool_result_fields.as_ref().unwrap()["execution_started"],
                    false
                );
            }
        }
        assert!(
            arrivals.try_recv().is_err(),
            "the queued tool never reached its executor"
        );
        assert!(!cancel.is_cancelled());
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn callback_rejection_closes_an_outstanding_sandbox_approval() {
        struct CallbackWake(tokio::sync::Notify);
        impl std::task::Wake for CallbackWake {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.notify_one();
            }
            fn wake_by_ref(self: &std::sync::Arc<Self>) {
                self.0.notify_one();
            }
        }
        for drop_responder in [false, true] {
            let (mut fixture, mut arrivals) = ParallelBatchFixture::new().await;
            let release_rejection = std::sync::Arc::new(tokio::sync::Notify::new());
            let received = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
            let router = axum::Router::new().route(
                "/tools/result",
                axum::routing::post({
                    let gate = release_rejection.clone();
                    let received = received.clone();
                    move |axum::Json(body): axum::Json<Value>| {
                        let gate = gate.clone();
                        let received = received.clone();
                        async move {
                            let reject = body["request_id"] == "rejected-memory";
                            received.lock().unwrap().push(body);
                            let status = if reject {
                                gate.notified().await;
                                axum::http::StatusCode::FORBIDDEN
                            } else {
                                axum::http::StatusCode::OK
                            };
                            (status, axum::Json(serde_json::json!({"ok": !reject})))
                        }
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            fixture.api = astra_thin_client::ThinClient::new(
                &format!("http://{}", listener.local_addr().unwrap()),
                None,
            )
            .unwrap();
            let callback_server =
                tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let project = base.path().join("project");
            let outside = base.path().join("outside");
            std::fs::create_dir(&project).unwrap();
            std::fs::create_dir(&outside).unwrap();
            let outside_path = outside.join("private.txt");
            let inside_path = project.join("inside.txt");
            std::fs::write(&outside_path, "not approved").unwrap();
            std::fs::write(&inside_path, "initially allowed").unwrap();
            let path = project.join("current.txt");
            retarget_symlink(&path, &inside_path);
            // Leave one slot for the memory sibling. The file tool cannot execute
            // until the symlink is retargeted after batch preflight.
            let _held_capacity = hold_all_but_one_tool_execution_slot().await;
            let mut pm =
                crate::cli::permission_manager::PermissionManager::with_project(false, &project);
            pm.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
            let (approval_tx, mut approvals) = tokio::sync::mpsc::channel(4);
            let mut host = fixture.host(&project, None);
            host.perm_manager = Some(&mut pm);
            host.approval_request_tx = Some(approval_tx);
            let executor = host.executor.clone();
            let requests = vec![
                parallel_recall("first", "rejected-memory"),
                parallel_batch_request(
                    "second",
                    "sandbox-read",
                    "read_file",
                    serde_json::json!({"path": path}),
                ),
            ];
            let mut batch = Box::pin(host.execute_tools_batch(requests.clone()));
            let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    _ = &mut batch => panic!("memory sibling must start"),
                    arrival = arrivals.recv() => arrival.unwrap(),
                }
            })
            .await
            .unwrap();
            retarget_symlink(&path, &outside_path);
            release.send(()).unwrap();
            let mut approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    _ = &mut batch => panic!("sandbox approval must be requested"),
                    request = approvals.recv() => request.unwrap(),
                }
            })
            .await
            .unwrap();
            let results = if drop_responder {
                // Poll the suspended batch with a dedicated waker. With the HTTP
                // response held, its callback JoinSet can only wake when released.
                let signal = std::sync::Arc::new(CallbackWake(tokio::sync::Notify::new()));
                {
                    let waker = std::task::Waker::from(signal.clone());
                    let mut cx = std::task::Context::from_waker(&waker);
                    assert!(std::future::Future::poll(batch.as_mut(), &mut cx).is_pending());
                }
                release_rejection.notify_one();
                tokio::time::timeout(std::time::Duration::from_secs(5), signal.0.notified())
                    .await
                    .unwrap();
                drop(approval.response_tx);
                tokio::time::timeout(std::time::Duration::from_secs(5), batch)
                    .await
                    .unwrap()
            } else {
                release_rejection.notify_one();
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! { biased; _ = approval.response_tx.closed() => {}, _ = &mut batch => panic!("the approval receiver must close first") }
            }).await.expect("failed callback closes the obsolete approval");
                batch.await
            };
            assert!(
                results[1]
                    .output
                    .contains("earlier result could not be confirmed"),
                "{}",
                results[1].output
            );
            assert_eq!(results[1].status, "rejected");
            assert!(executor.resolve_checked(&path.to_string_lossy()).is_err());
            let received = received.lock().unwrap();
            assert_eq!(received.len(), requests.len());
            for request in &requests {
                assert!(
                    received
                        .iter()
                        .any(|body| body["request_id"] == request.request_id)
                );
            }
            let body = received
                .iter()
                .find(|body| body["request_id"] == "sandbox-read")
                .unwrap();
            assert_eq!(body["output"], results[1].output);
            callback_server.abort();
        }
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn terminal_does_not_retry_a_sandbox_denial_or_record_a_fake_decision() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let project = base.path().join("project");
        let outside = base.path().join("outside");
        std::fs::create_dir(&project).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let outside_path = outside.join("private.txt");
        let inside_path = project.join("inside.txt");
        std::fs::write(&outside_path, "TOP-SECRET-CONTENT").unwrap();
        std::fs::write(&inside_path, "allowed").unwrap();
        let link = project.join("current.txt");
        retarget_symlink(&link, &inside_path);
        let _held_capacity = hold_all_but_one_tool_execution_slot().await;
        let mut manager =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        manager.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
        let (approval_tx, mut approvals) = tokio::sync::mpsc::channel(4);
        let mut host = fixture.host(&project, None);
        host.perm_manager = Some(&mut manager);
        host.approval_request_tx = Some(approval_tx);
        let executor = host.executor.clone();
        let (observer, edge) = host.split();
        let requests = vec![
            parallel_recall("first", "held-memory"),
            parallel_batch_request(
                "second",
                "sandbox-read",
                "read_file",
                serde_json::json!({"path": link}),
            ),
        ];
        let mut batch = Box::pin(edge.execute_tools_batch(requests));
        let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("memory sibling must start"),
                arrival = arrivals.recv() => arrival.unwrap(),
            }
        })
        .await
        .unwrap();
        retarget_symlink(&link, &outside_path);
        release.send(()).unwrap();
        let mut approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("sandbox approval must be requested"),
                request = approvals.recv() => request.unwrap(),
            }
        })
        .await
        .unwrap();
        observer.on_edge_admission_closed();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                biased;
                _ = approval.response_tx.closed() => {},
                _ = &mut batch => panic!("the approval receiver must close first"),
            }
        })
        .await
        .unwrap();
        let results = batch.await;
        let denied = results
            .iter()
            .find(|r| r.request_id == "sandbox-read")
            .unwrap();
        assert_eq!(denied.status, "rejected");
        assert!(!denied.output.contains("TOP-SECRET-CONTENT"));
        assert!(executor.resolve_checked(&link.to_string_lossy()).is_err());
        assert_eq!(
            fixture.callbacks.received_requests().await.unwrap().len(),
            2
        );
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn decided_sandbox_result_is_delivered_while_another_approval_waits() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let project = base.path().join("project");
        let first = base.path().join("external-one");
        let second = base.path().join("external-two");
        for dir in [&project, &first, &second] {
            std::fs::create_dir(dir).unwrap();
        }
        std::fs::write(first.join("a.txt"), "first").unwrap();
        std::fs::write(second.join("b.txt"), "second").unwrap();
        let inside_first = project.join("first.txt");
        let inside_second = project.join("second");
        std::fs::write(&inside_first, "initially allowed").unwrap();
        std::fs::create_dir(&inside_second).unwrap();
        let first_link = project.join("first-link.txt");
        let second_link = project.join("second-link");
        retarget_symlink(&first_link, &inside_first);
        retarget_symlink(&second_link, &inside_second);
        let _held_capacity = hold_all_but_one_tool_execution_slot().await;
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        pm.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
        let (approval_tx, mut approvals) = tokio::sync::mpsc::channel(4);
        let mut host = fixture.host(&project, None);
        host.perm_manager = Some(&mut pm);
        host.approval_request_tx = Some(approval_tx);
        let denied = parallel_batch_request(
            "first",
            "denied-one",
            "read_file",
            serde_json::json!({"path": &first_link}),
        );
        let mut held = parallel_recall("first", "held-memory");
        held.run_id = denied.run_id.clone();
        held.turn_chain_id = denied.turn_chain_id.clone();
        let requests = vec![
            held,
            denied,
            parallel_batch_request(
                "second",
                "denied-two",
                "list_dir",
                serde_json::json!({"path": &second_link}),
            ),
        ];
        let mut batch = Box::pin(host.execute_tools_batch(requests.clone()));
        let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("parallel sibling must start first"),
                _ = approvals.recv() => panic!("approval began before sibling execution"),
                arrival = arrivals.recv() => arrival.unwrap(),
            }
        })
        .await
        .unwrap();
        retarget_symlink(&first_link, &first.join("a.txt"));
        retarget_symlink(&second_link, &second);
        release.send(()).unwrap();
        let first_approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("first approval must be requested"),
                request = approvals.recv() => request.unwrap(),
            }
        })
        .await
        .unwrap();
        first_approval
            .response_tx
            .send(chat_stream::ApprovalResponse::Deny)
            .unwrap();
        let second_approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("second approval must remain pending"),
                request = approvals.recv() => request.unwrap(),
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let ids: Vec<_> = fixture
                    .callbacks
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .map(|request| {
                        serde_json::from_slice::<Value>(&request.body).unwrap()["request_id"]
                            .as_str()
                            .unwrap()
                            .to_owned()
                    })
                    .collect();
                if ids.iter().any(|id| id == "denied-one")
                    && ids.iter().any(|id| id == "held-memory")
                {
                    break;
                }
                tokio::select! {
                    _ = &mut batch => panic!("second approval is still pending"),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {},
                }
            }
        })
        .await
        .expect("the first decision and its blocked sibling are delivered while the second waits");
        second_approval
            .response_tx
            .send(chat_stream::ApprovalResponse::Deny)
            .unwrap();
        let results = batch.await;
        fixture.assert_settlements(&requests, &results).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn fast_child_result_is_delivered_while_another_child_is_still_running() {
        for earlier_deadline in [false, true] {
            let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
            let workspace = tempdir().unwrap();
            let mut host = fixture.host(workspace.path(), None);
            let slow = parallel_recall("first", "slow-child");
            let mut later = parallel_recall("first", "same-run-later");
            later.run_id = slow.run_id.clone();
            later.turn_chain_id = slow.turn_chain_id.clone();
            if earlier_deadline {
                later.execution_deadline_unix_ms -= 1;
            }
            let requests = vec![slow, later, parallel_recall("second", "fast-child")];
            let mut batch = Box::pin(host.execute_tools_batch(requests.clone()));
            let mut gates = std::collections::HashMap::new();
            for _ in 0..3 {
                let (id, gate) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! {
                        _ = &mut batch => panic!("batch must wait for all tools"),
                        arrival = arrivals.recv() => arrival.expect("tool arrived"),
                    }
                })
                .await
                .expect("all tools start");
                gates.insert(id, gate);
            }
            gates.remove("same-run-later").unwrap().send(()).unwrap();
            gates.remove("fast-child").unwrap().send(()).unwrap();
            let callbacks =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let callbacks = fixture.callbacks.received_requests().await.unwrap();
                        let ids: Vec<_> = callbacks.iter().map(|request| {
                        serde_json::from_slice::<Value>(&request.body).unwrap()["request_id"]
                            .as_str().unwrap().to_owned()
                    }).collect();
                        if fixture.active.load(std::sync::atomic::Ordering::SeqCst) == 1
                            && ids.iter().any(|id| id == "fast-child")
                            && ids.iter().any(|id| id == "same-run-later")
                        {
                            break ids;
                        }
                        tokio::select! {
                            _ = &mut batch => panic!("slow sibling is still running"),
                            _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {},
                        }
                    }
                })
                .await
                .expect("completed results must be delivered without waiting for a slow sibling");
            assert!(callbacks.contains(&"same-run-later".to_string()));
            gates.remove("slow-child").unwrap().send(()).unwrap();
            let results = batch.await;
            fixture.assert_settlements(&requests, &results).await;
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cancelled_batch_delivers_sibling_that_finishes_after_cancellation() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let slow = parallel_recall("first", "slow-cancelled");
        let mut later = parallel_recall("first", "later-cancelled");
        later.run_id = slow.run_id.clone();
        later.turn_chain_id = slow.turn_chain_id.clone();
        let requests = vec![slow, later];
        let mut batch = Box::pin(host.execute_tools_batch(requests.clone()));
        let mut gates = std::collections::HashMap::new();
        for _ in 0..2 {
            let (id, gate) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    _ = &mut batch => panic!("both tools must start"),
                    arrival = arrivals.recv() => arrival.unwrap(),
                }
            })
            .await
            .unwrap();
            gates.insert(id, gate);
        }
        cancel.cancel();
        gates.remove("later-cancelled").unwrap().send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if fixture
                    .callbacks
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .any(|request| {
                        serde_json::from_slice::<Value>(&request.body).unwrap()["request_id"]
                            == "later-cancelled"
                    })
                {
                    break;
                }
                tokio::select! {
                    _ = &mut batch => panic!("slow tool is still running"),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {},
                }
            }
        })
        .await
        .expect("completed sibling must be submitted while slow execution settles");
        gates.remove("slow-cancelled").unwrap().send(()).unwrap();
        let results = batch.await;
        fixture.assert_settlements(&requests, &results).await;
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn cancellation_reports_sandbox_denial_without_waiting_for_slow_sibling() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let project = base.path().join("project");
        let outside = base.path().join("outside");
        std::fs::create_dir(&project).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let outside_target = outside.join("private.txt");
        let inside_target = project.join("inside.txt");
        std::fs::write(&outside_target, "outside").unwrap();
        std::fs::write(&inside_target, "initially allowed").unwrap();
        let target = project.join("current.txt");
        retarget_symlink(&target, &inside_target);
        let mut held_capacity = hold_all_but_one_tool_execution_slot().await;
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, &project);
        pm.set_mode(crate::cli::permission_manager::PermissionMode::Prompt);
        let mut host = fixture.host(&project, Some(&cancel));
        host.perm_manager = Some(&mut pm);
        let denied = parallel_batch_request(
            "first",
            "cancel-denied",
            "read_file",
            serde_json::json!({"path": &target}),
        );
        let mut slow = parallel_recall("first", "cancel-slow");
        slow.run_id = denied.run_id.clone();
        slow.turn_chain_id = denied.turn_chain_id.clone();
        let requests = vec![slow, denied];
        let mut batch = Box::pin(host.execute_tools_batch(requests.clone()));
        let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("slow tool must start"),
                arrival = arrivals.recv() => arrival.unwrap(),
            }
        })
        .await
        .unwrap();
        retarget_symlink(&target, &outside_target);
        // Release one additional slot so the denied tool can execute while the
        // slow sibling remains active. The denied execution queued before this
        // probe, so acquiring the next permit waits for it to settle without
        // waiting for the slow sibling.
        let execution_slot = held_capacity.split(1).unwrap();
        drop(execution_slot);
        let tool_permits = astra_turn_core::parallel_tool_exec::shared_tool_semaphore();
        tokio::select! {
            _ = &mut batch => panic!("slow tool must remain active"),
            _ = tokio::task::yield_now() => {},
        }
        let completed_permit = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut batch => panic!("slow tool must remain active"),
                permit = tool_permits.acquire() => permit.unwrap(),
            }
        })
        .await
        .expect("sandbox-denied execution must settle");
        drop(completed_permit);
        cancel.cancel();
        let denied_result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(request) = fixture
                    .callbacks
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .find(|request| {
                        serde_json::from_slice::<Value>(&request.body).unwrap()["request_id"]
                            == "cancel-denied"
                    })
                {
                    break serde_json::from_slice::<Value>(&request.body).unwrap();
                }
                tokio::select! {
                    _ = &mut batch => panic!("slow tool is still running"),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {},
                }
            }
        })
        .await
        .expect("sandbox denial must be delivered during cancellation");
        assert_eq!(denied_result["status"], "rejected");
        assert_eq!(
            denied_result["tool_result_fields"]["error_kind"],
            "sandbox_denied"
        );
        assert!(
            denied_result["output"]
                .as_str()
                .unwrap()
                .contains("sandbox retry cancelled")
        );
        release.send(()).unwrap();
        let results = batch.await;
        fixture.assert_settlements(&requests, &results).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn callback_405_reports_what_happened_to_the_local_tool() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(405).set_body_string(
                r#"<html><textarea>{"traceid":"callback-trace-42"}</textarea></html>"#,
            ))
            .with_priority(1)
            .expect(2)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        for (id, expired, expected) in [
            ("executed", false, "Bash reported success on this device."),
            ("rejected", true, "Bash was not started."),
        ] {
            let mut host = fixture.host(workspace.path(), None);
            let mut request = parallel_batch_request(
                "owner",
                id,
                "bash",
                serde_json::json!({"command":"printf x >> proof.txt"}),
            );
            if expired {
                request.execution_deadline_at = tokio::time::Instant::now();
                request.execution_deadline_unix_ms = 1;
            }
            let results = host.execute_tools_batch(vec![request]).await;
            assert_eq!(
                results[0].status,
                if expired { "rejected" } else { "completed" },
                "{}",
                results[0].output
            );
            let failure = host.callback_failure.as_ref().unwrap();
            let (shown, detail) = failure
                .message
                .split_once(crate::cli::ui_adapter::ERROR_DETAILS)
                .unwrap();
            assert!(shown.starts_with(expected), "{shown}");
            assert!(
                detail.contains("405") && detail.contains("callback-trace-42"),
                "{detail}"
            );
            assert!(!detail.contains("<html>"));
            assert_eq!(
                std::fs::read_to_string(workspace.path().join("proof.txt")).unwrap(),
                "x"
            );
        }
        assert_eq!(
            fixture.callbacks.received_requests().await.unwrap().len(),
            2
        );
    }

    #[tokio::test]
    async fn successive_callback_failures_keep_identity_and_strongest_category() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let mut host = fixture.host(workspace.path(), None);
        for (run, request, status, body, expected) in [
            (
                "run-unknown",
                "req-unknown",
                403,
                "{}",
                astra_core::ErrorKind::Unknown,
            ),
            (
                "run-db",
                "req-db",
                503,
                r#"{"error_code":"database_error"}"#,
                astra_core::ErrorKind::DatabaseError,
            ),
            (
                "run-conflict",
                "req-conflict",
                409,
                r#"{"error_code":"edge_callback_payload_conflict"}"#,
                astra_core::ErrorKind::ContractViolation,
            ),
            (
                "run-auth",
                "req-auth",
                401,
                "{}",
                astra_core::ErrorKind::Auth,
            ),
        ] {
            let error = astra_thin_client::ThinClientError::Api {
                status: reqwest::StatusCode::from_u16(status).unwrap(),
                body: body.into(),
            };
            host.record_tool_result_callback_failures(&[(run.into(), request.into(), error)], []);
            assert_eq!(host.callback_failure.as_ref().unwrap().kind, expected);
            assert_eq!(host.callback_failure_run_id.as_deref(), Some(run));
        }
        let message = &host.callback_failure.as_ref().unwrap().message;
        for request in ["req-unknown", "req-db", "req-conflict", "req-auth"] {
            assert!(message.contains(request));
        }
    }

    #[tokio::test]
    async fn single_callback_failure_survives_physical_stream_cancellation() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let arrived = std::sync::Arc::new(tokio::sync::Notify::new());
        let signal = arrived.clone();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .and(wiremock::matchers::body_partial_json(
                serde_json::json!({"request_id":"single"}),
            ))
            .respond_with(move |_: &wiremock::Request| {
                signal.notify_one();
                ResponseTemplate::new(403).set_delay(std::time::Duration::from_millis(250))
            })
            .with_priority(1)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        let parent = tokio_util::sync::CancellationToken::new();
        let physical = parent.child_token();
        let mut host = fixture.host(workspace.path(), Some(&physical));
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "run-single".into(),
                turn_chain_id: "turn".into(),
                request_id: "single".into(),
                edge_agent_id: "edge-test".into(),
                status: "completed".into(),
                output: "result".into(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        let result = {
            let post = host.post_tool_result_with_auth_retry(&body, None);
            tokio::pin!(post);
            tokio::select! {
                _ = arrived.notified() => physical.cancel(),
                result = &mut post => panic!("callback must still be in flight: {result:?}"),
            }
            post.await
        };
        assert!(matches!(result, Err(PostToolResultError::RequestFailed(_))));
        assert!(!parent.is_cancelled());
        let failure = host
            .callback_failure
            .as_ref()
            .expect("callback error must survive stream cancellation");
        assert!(failure.message.contains("run-single"));
        assert!(failure.message.contains("single"));
        assert_eq!(failure.kind, astra_core::ErrorKind::Unknown);
    }

    #[tokio::test]
    async fn stream_break_retains_inflight_callback_failures() {
        use futures_util::StreamExt;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let server = MockServer::start().await;
        let arrived = Arc::new(AtomicUsize::new(0));
        let stream_break = Arc::new(tokio::sync::Notify::new());
        let callback_arrived = arrived.clone();
        let break_signal = stream_break.clone();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                if callback_arrived.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                    break_signal.notify_one();
                }
                let status = if body["request_id"] == "one" {
                    401
                } else {
                    403
                };
                ResponseTemplate::new(status).set_delay(std::time::Duration::from_millis(250))
            })
            .expect(2)
            .mount(&server)
            .await;
        let workspace = tempdir().unwrap();
        std::fs::write(workspace.path().join("one.txt"), "one").unwrap();
        std::fs::write(workspace.path().join("two.txt"), "two").unwrap();
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let executor = Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let parent = tokio_util::sync::CancellationToken::new();
        let physical = parent.child_token();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "token",
                executor_id: "edge",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: Some(&physical),
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let event = |id, path| {
            serde_json::json!({
                "type": "tool_request", "session_id": "session", "run_id": "run", "turn_chain_id": "turn",
                "request_id": id, "schema_admitted_by_server": true, "execution_timeout_ms": 300000,
                "command_timeout_cap_ms": 30000, "execution_deadline_unix_ms": 4102444800000u64,
                "tool": "read_file", "args": {"path": path},
            })
        };
        let wire = format!(
            "data: {{\"type\":\"session_info\",\"session_id\":\"session\",\"run_id\":\"run\"}}\n\ndata: {}\n\ndata: {}\n\n",
            event("one", "one.txt"),
            event("two", "two.txt")
        );
        let mut chunks = Box::pin(
            futures_util::stream::iter(vec![Ok::<Vec<u8>, String>(wire.into_bytes())]).chain(
                futures_util::stream::once(async move {
                    stream_break.notified().await;
                    Err("synthetic stream break".to_string())
                }),
            ),
        );
        let (_, abort) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::consume_sse_stream_cancellable(
                &mut chunks,
                &mut host,
                std::time::Duration::from_secs(3),
                Some(&physical),
                None,
            ),
        )
        .await
        .expect("in-flight callbacks and stream must settle");
        assert_eq!(abort, Some(astra_core::ErrorKind::StreamTransport));
        assert!(physical.is_cancelled());
        assert!(!parent.is_cancelled());
        assert!(host.auth_failure);
        let failure = host
            .callback_failure
            .as_ref()
            .expect("callback failure must survive stream break");
        assert_eq!(failure.kind, astra_core::ErrorKind::Auth);
        assert!(failure.message.contains("one"));
        assert!(failure.message.contains("two"));
        assert_eq!(arrived.load(Ordering::SeqCst), 2);
    }

    fn queued_test_callback(
        tool: &str,
        body: astra_thin_client::ToolResultRequest,
        deadline: tokio::time::Instant,
    ) -> super::QueuedParallelCallback {
        assert_eq!(body.status, "completed");
        super::QueuedParallelCallback {
            identity: Some(ToolResultIdentity {
                work_attribution: None,
                session_id: body.session_id,
                run_id: body.run_id.clone(),
                turn_chain_id: body.turn_chain_id,
                request_id: body.request_id.clone(),
                execution_deadline_unix_ms: u64::MAX,
                execution_deadline_at: deadline,
            }),
            run_id: body.run_id,
            request_id: body.request_id,
            edge_agent_id: body.edge_agent_id,
            tool: tool.to_string(),
            outcome: std::sync::Arc::new(crate::edge_tools::ToolExecutionOutcome {
                sandbox_approval_scope: None,
                output: body.output,
                tool_result_fields: body.tool_result_fields,
                is_error: false,
            }),
            duration_ms: body.duration_ms,
            deadline,
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn queued_child_rejection_keeps_owner_after_callback_failure() {
        use futures_util::StreamExt;
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let (fixture, _) = ParallelBatchFixture::new().await;
        let arrived = std::sync::Arc::new(tokio::sync::Notify::new());
        let signal = arrived.clone();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |_: &wiremock::Request| {
                signal.notify_one();
                ResponseTemplate::new(403).set_delay(std::time::Duration::from_millis(300))
            })
            .with_priority(1)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        std::fs::write(workspace.path().join("first.txt"), "first result").unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let first = concat!(
            "data: {\"type\":\"session_info\",\"session_id\":\"root-session\",\"run_id\":\"root-run\"}\n\n",
            "data: {\"type\":\"tool_request\",\"session_id\":\"root-session\",\"run_id\":\"root-run\",\"turn_chain_id\":\"root-chain\",\"request_id\":\"first\",\"tool\":\"read_file\",\"args\":{\"path\":\"first.txt\"},\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"execution_deadline_unix_ms\":4102444800000}\n\n",
        );
        let child = "data: {\"type\":\"tool_request\",\"session_id\":\"child-session\",\"run_id\":\"child-run\",\"turn_chain_id\":\"child-chain\",\"request_id\":\"child\",\"tool\":\"read_file\",\"args\":{\"path\":\"never-read.txt\"},\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"execution_deadline_unix_ms\":4102444800000}\n\n";
        let stream =
            futures_util::stream::iter(vec![Ok::<Vec<u8>, String>(first.as_bytes().to_vec())])
                .chain(futures_util::stream::once(async move {
                    arrived.notified().await;
                    Ok(child.as_bytes().to_vec())
                }))
                .chain(futures_util::stream::pending());
        let mut stream = Box::pin(stream);
        let (result, abort) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            super::consume_sse_stream_cancellable(
                &mut stream,
                &mut host,
                super::stream_idle_timeout(),
                Some(&cancel),
                None,
            ),
        )
        .await
        .expect("callback failure must settle the stream");
        assert_eq!(abort, Some(astra_core::ErrorKind::Cancelled));
        let child = result
            .tool_results
            .iter()
            .find(|result| result.request_id == "child")
            .expect("the accepted child is retained");
        assert_eq!(
            (&*child.session_id, &*child.run_id, &*child.turn_chain_id),
            ("child-session", "child-run", "child-chain")
        );
        assert!(child.local_only);
        assert_eq!(
            child.tool_result_fields.as_ref().unwrap()["execution_fact"],
            "not_executed"
        );
        assert!(!host.tool_result_identities.contains_key("child"));
        host.journal_child_callback_observations(&result.tool_results, "local observations");
        let journal = session_journal::read_journal("child-session").unwrap();
        assert!(journal.iter().any(|event| {
            event
                .producer_scope
                .as_ref()
                .is_some_and(|scope| scope.run_id == "child-run")
                && event.tool_calls.as_ref().is_some_and(|calls| {
                    calls.iter().any(|call| {
                        call.tool_call_id.as_deref() == Some("child") && !call.was_executed()
                    })
                })
        }));
        let callbacks = fixture.callbacks.received_requests().await.unwrap();
        assert_eq!(
            callbacks.len(),
            1,
            "the child must not be posted under a failed callback owner"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn root_terminal_in_large_received_chunk_prevents_queued_write() {
        use futures_util::StreamExt;
        let (fixture, _) = ParallelBatchFixture::new().await;
        let arrived = std::sync::Arc::new(tokio::sync::Notify::new());
        let signal = arrived.clone();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |_: &wiremock::Request| {
                signal.notify_one();
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"ok": true}))
                    .set_delay(std::time::Duration::from_millis(300))
            })
            .with_priority(1)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        std::fs::write(workspace.path().join("first.txt"), "first result").unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let first = concat!(
            "data: {\"type\":\"session_info\",\"session_id\":\"root-session\",\"run_id\":\"root-run\"}\n\n",
            "data: {\"type\":\"tool_request\",\"session_id\":\"root-session\",\"run_id\":\"root-run\",\"turn_chain_id\":\"root-chain\",\"request_id\":\"first\",\"tool\":\"read_file\",\"args\":{\"path\":\"first.txt\"},\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"execution_deadline_unix_ms\":4102444800000}\n\n",
        );
        let write = serde_json::json!({
            "type":"tool_request", "session_id":"root-session", "run_id":"root-run",
            "turn_chain_id":"root-chain", "request_id":"late-write", "tool":"write_file",
            "args":{"path":"must-not-exist.txt", "content":"x".repeat(1024 * 1024 + 1)},
            "schema_admitted_by_server":true, "execution_timeout_ms":300000,
            "execution_deadline_unix_ms":4102444800000u64
        });
        let second = format!(
            "data: {write}\n\ndata: {{\"type\":\"run_finished\",\"run_id\":\"root-run\",\"status\":\"cancelled\"}}\n\n"
        );
        let stream =
            futures_util::stream::iter(vec![Ok::<Vec<u8>, String>(first.as_bytes().to_vec())])
                .chain(futures_util::stream::once(async move {
                    arrived.notified().await;
                    Ok(second.into_bytes())
                }))
                .chain(futures_util::stream::pending());
        let mut stream = Box::pin(stream);
        let (result, abort) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            super::consume_sse_stream_cancellable(
                &mut stream,
                &mut host,
                super::stream_idle_timeout(),
                Some(&cancel),
                None,
            ),
        )
        .await
        .expect("terminal must settle accepted execution");
        assert_eq!(abort, Some(astra_core::ErrorKind::Cancelled));
        assert_eq!(result.tool_results.len(), 1);
        assert_eq!(result.tool_results[0].request_id, "first");
        assert!(!workspace.path().join("must-not-exist.txt").exists());
        let callbacks = fixture.callbacks.received_requests().await.unwrap();
        assert_eq!(callbacks.len(), 1, "unstarted write must not be posted");
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn callback_capacity_is_shared_and_queued_deadline_is_not_extended() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let (arrivals_tx, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new().route(
            "/tools/result",
            axum::routing::post({
                let active = active.clone();
                let peak = peak.clone();
                move |axum::Json(body): axum::Json<Value>| {
                    let active = active.clone();
                    let peak = peak.clone();
                    let arrivals_tx = arrivals_tx.clone();
                    async move {
                        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(current, Ordering::SeqCst);
                        let (release, hold) = tokio::sync::oneshot::channel();
                        arrivals_tx
                            .send((body["request_id"].as_str().unwrap().to_string(), release))
                            .unwrap();
                        let _ = hold.await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        axum::Json(serde_json::json!({"ok": true}))
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let workspace = tempdir().unwrap();
        let executor = Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let target = super::EdgeCallbackTarget {
            api: astra_thin_client::ThinClient::new(&url, None).unwrap(),
            token: "tok".into(),
            executor_id: "edge-test".into(),
            owner: None,
            cancel: None,
            status_tx: None,
            status_reported: None,
        };
        let mut owners: Vec<_> = (0..5)
            .map(|_| super::ParallelCallbacks::new(target.clone(), executor.clone()))
            .collect();
        let make = |id: String, deadline| {
            let body = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "session".into(),
                    run_id: "run".into(),
                    turn_chain_id: "turn".into(),
                    request_id: id.clone(),
                    edge_agent_id: "edge-test".into(),
                    status: "completed".into(),
                    output: id,
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            );
            queued_test_callback("read_file", body, deadline)
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        // A busy stream cannot occupy every process-wide slot before B arrives.
        for index in 0..8 {
            owners[0].enqueue(make(format!("a-{index}"), deadline));
        }
        let mut held = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for _ in 0..super::EDGE_CALLBACK_STREAM_WINDOW {
            let (id, release) =
                tokio::time::timeout(std::time::Duration::from_secs(10), arrivals.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(id.starts_with("a-"));
            seen.insert(id);
            held.push(release);
        }
        for index in 0..8 {
            owners[1].enqueue(make(format!("b-{index}"), deadline));
        }
        let (id, release) =
            tokio::time::timeout(std::time::Duration::from_secs(10), arrivals.recv())
                .await
                .expect("B must enter while A's callbacks are held")
                .unwrap();
        assert!(id.starts_with("b-"));
        seen.insert(id);
        held.push(release);
        for (owner_index, owner) in owners.iter_mut().enumerate().skip(2) {
            for index in 0..8 {
                owner.enqueue(make(format!("{owner_index}-{index}"), deadline));
            }
        }
        for _ in held.len()..super::EDGE_CALLBACK_DELIVERY_CAPACITY {
            let (id, release) =
                tokio::time::timeout(std::time::Duration::from_secs(10), arrivals.recv())
                    .await
                    .unwrap()
                    .unwrap();
            seen.insert(id);
            held.push(release);
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), arrivals.recv())
                .await
                .is_err()
        );
        owners[0].enqueue(make(
            "must-expire".into(),
            tokio::time::Instant::now() + std::time::Duration::from_millis(300),
        ));
        let expired =
            tokio::time::timeout(std::time::Duration::from_secs(3), owners[0].join_next())
                .await
                .expect("queued deadline must not wait for held callbacks")
                .unwrap()
                .unwrap();
        assert_eq!(expired.2, "must-expire");
        assert!(
            expired
                .1
                .0
                .unwrap_err()
                .to_string()
                .contains("was not sent")
        );
        for release in held {
            release.send(()).unwrap();
        }
        let mut drains = Box::pin(futures_util::future::join_all(owners.into_iter().map(
            |mut owner| async move {
                let mut results = Vec::new();
                while let Some(result) = owner.join_next().await {
                    results.push(result.unwrap());
                }
                results
            },
        )));
        for _ in super::EDGE_CALLBACK_DELIVERY_CAPACITY..40 {
            let (id, release) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::select! {
                    _ = &mut drains => panic!("all callbacks must enter the server"),
                    event = arrivals.recv() => event.unwrap(),
                }
            })
            .await
            .unwrap();
            seen.insert(id);
            release.send(()).unwrap();
        }
        let results = tokio::time::timeout(std::time::Duration::from_secs(10), drains)
            .await
            .unwrap();
        assert!(results.iter().all(|results| results.len() == 8));
        assert!(
            results
                .into_iter()
                .flatten()
                .all(|result| result.1.0.is_ok())
        );
        assert_eq!(seen.len(), 40);
        assert!(!seen.contains("must-expire"));
        assert_eq!(
            peak.load(Ordering::SeqCst),
            super::EDGE_CALLBACK_DELIVERY_CAPACITY
        );
        assert_eq!(active.load(Ordering::SeqCst), 0);
        server.abort();
    }

    #[tokio::test]
    async fn cancelled_queue_still_attempts_already_completed_result() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let target = super::EdgeCallbackTarget {
            api: fixture.api.clone(),
            token: "tok".into(),
            executor_id: "edge-test".into(),
            owner: None,
            cancel: Some(cancel.clone()),
            status_tx: None,
            status_reported: None,
        };
        let mut callbacks = super::ParallelCallbacks::new(
            target,
            std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path())),
        );
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        for _ in 0..super::EDGE_CALLBACK_STREAM_WINDOW {
            let release = release.clone();
            callbacks.tasks.spawn(async move {
                release.notified().await;
                ("run".into(), (Ok(Value::Null), None), "held".into())
            });
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "run".into(),
                turn_chain_id: "turn".into(),
                request_id: "completed".into(),
                edge_agent_id: "edge-test".into(),
                status: "completed".into(),
                output: "already executed".into(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        callbacks.enqueue(queued_test_callback("read_file", body, deadline));
        cancel.cancel();
        assert!(
            callbacks.try_join_next().is_none(),
            "cancellation alone must not discard the queued result"
        );
        release.notify_one();
        assert_eq!(callbacks.join_next().await.unwrap().unwrap().2, "held");
        let delivered =
            tokio::time::timeout(std::time::Duration::from_secs(5), callbacks.join_next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        assert_eq!(delivered.2, "completed");
        assert!(delivered.1.0.is_ok());
        assert_eq!(
            fixture.callbacks.received_requests().await.unwrap().len(),
            1
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn callback_warning_pipe_is_nonblocking() {
        const CHILD_MODE: &str = "ASTRA_TEST_CALLBACK_WARNING_PIPE";
        if let Some(mode) = std::env::var_os(CHILD_MODE) {
            // SAFETY: these fcntl calls operate only on this isolated child
            // process's stderr and restore its original flags before testing.
            let original = unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_GETFL) };
            assert!(original >= 0);
            if mode == "full" {
                // SAFETY: stderr belongs to this subprocess and the flags are restored.
                assert_eq!(
                    unsafe {
                        libc::fcntl(
                            libc::STDERR_FILENO,
                            libc::F_SETFL,
                            original | libc::O_NONBLOCK,
                        )
                    },
                    0
                );
                let bytes = [120_u8; 8192];
                loop {
                    // SAFETY: bytes is valid for the duration of this call.
                    let written = unsafe {
                        libc::write(libc::STDERR_FILENO, bytes.as_ptr().cast(), bytes.len())
                    };
                    if written < 0 {
                        assert_eq!(
                            std::io::Error::last_os_error().kind(),
                            std::io::ErrorKind::WouldBlock
                        );
                        break;
                    }
                }
                // SAFETY: restore the descriptor flags saved above.
                assert_eq!(
                    unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_SETFL, original) },
                    0
                );
            }
            let written = crate::cli::stream::output_sink::try_write_stderr_line(
                "callback warning before settlement",
            );
            assert_eq!(written, mode == "free");
            // SAFETY: F_GETFL reads the current descriptor flags without mutation.
            assert_eq!(
                unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_GETFL) },
                original
            );
            return;
        }
        for mode in ["free", "full"] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "cli::stream::stream_render::tests::callback_warning_pipe_is_nonblocking",
                    "--nocapture",
                ])
                .env(CHILD_MODE, mode)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let started = std::time::Instant::now();
            loop {
                if child.try_wait().unwrap().is_some() {
                    break;
                }
                if started.elapsed() > std::time::Duration::from_secs(10) {
                    child.kill().unwrap();
                    child.wait().unwrap();
                    panic!("warning blocked on {mode} stderr pipe");
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "warning child failed: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            if mode == "free" {
                assert!(
                    String::from_utf8_lossy(&output.stderr)
                        .contains("callback warning before settlement")
                );
            }
        }
    }

    #[test]
    fn fanout_completion_accepts_canonical_nonexecution_fact() {
        let fields = serde_json::json!({"execution_fact": "not_executed"});
        assert!(super::tool_completion_is_authoritative_with_fields(
            "agent_fanout",
            "Error: rejected",
            fields.as_object(),
        ));
        let conflict = serde_json::json!({"executed": true, "execution_fact": "not_executed"});
        assert!(!super::tool_completion_is_authoritative_with_fields(
            "agent_fanout",
            "Error: rejected",
            conflict.as_object(),
        ));
        let malformed = serde_json::json!({"executed": "false", "execution_fact": "not_executed"});
        assert!(!super::tool_completion_is_authoritative_with_fields(
            "agent_fanout",
            "Error: rejected",
            malformed.as_object(),
        ));
    }

    #[tokio::test]
    async fn rejected_batch_callback_progresses_while_observer_is_backpressured() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let (callback_tx, mut callbacks) = tokio::sync::mpsc::unbounded_channel();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let id = body["request_id"].as_str().unwrap().to_owned();
                callback_tx.send(id.clone()).unwrap();
                if id == "first" {
                    ResponseTemplate::new(403)
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true}))
                }
            })
            .with_priority(1)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        host.stream_event_tx = Some(tx.clone());
        host.last_bound_run_id = Some("root".into());
        tx.try_send(chat_stream::StreamEvent::SystemWarning("occupy".into()))
            .unwrap();
        let mut requests = vec![
            parallel_batch_request(
                "owner",
                "first",
                "write_file",
                serde_json::json!({
                    "path": "must-not-exist-first", "content": "x", "transaction_id": "tx"
                }),
            ),
            parallel_batch_request(
                "owner",
                "fanout",
                "agent_fanout",
                serde_json::json!({"action": "start", "agents": []}),
            ),
            parallel_batch_request(
                "owner",
                "second",
                "write_file",
                serde_json::json!({
                    "path": "must-not-exist-second", "content": "y"
                }),
            ),
        ];
        for request in &mut requests {
            request.run_id = "root".into();
        }
        let mut batch = Box::pin(host.execute_tools_batch(requests));
        let mut delivered = std::collections::HashSet::new();
        while delivered.len() < 3 {
            let id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    id = callbacks.recv() => id.unwrap(),
                    _ = &mut batch => panic!("completion must wait for the live observer"),
                }
            })
            .await
            .expect("every rejection callback must post while the observer remains full");
            delivered.insert(id);
        }
        assert!(
            delivered.contains("first")
                && delivered.contains("fanout")
                && delivered.contains("second")
        );
        assert!(
            !cancel.is_cancelled(),
            "internal failure must not cancel pending completion events"
        );
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::SystemWarning(_))
        ));
        let mut finished = None;
        let mut completed = Vec::new();
        while completed.len() < 3 {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    event = rx.recv() => if let Some(chat_stream::StreamEvent::ToolCompleted { tool_use_id, .. }) = event { completed.push(tool_use_id); },
                    result = &mut batch, if finished.is_none() => finished = Some(result),
                }
            }).await.expect("all rejection events must reach the resumed observer");
        }
        assert_eq!(completed, ["first", "fanout", "second"]);
        let results = match finished {
            Some(results) => results,
            None => tokio::time::timeout(std::time::Duration::from_secs(5), &mut batch)
                .await
                .unwrap(),
        };
        drop(batch);
        assert_eq!(results.len(), 3);
        for result in results {
            assert_eq!(result.status, "rejected");
            assert_eq!(
                result.tool_result_fields.as_ref().unwrap()["execution_fact"],
                "not_executed"
            );
        }
        assert!(cancel.is_cancelled());
        assert_eq!(
            host.callback_failure.as_ref().unwrap().kind,
            astra_core::ErrorKind::Unknown
        );
        assert!(!workspace.path().join("must-not-exist-first").exists());
        assert!(!workspace.path().join("must-not-exist-second").exists());
    }

    #[tokio::test]
    async fn single_result_callback_progresses_while_observer_is_backpressured() {
        for status in [200, 403] {
            let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
            let callback_arrived = std::sync::Arc::new(tokio::sync::Notify::new());
            let signal = callback_arrived.clone();
            Mock::given(method("POST"))
                .and(path("/tools/result"))
                .respond_with(move |_: &wiremock::Request| {
                    signal.notify_one();
                    ResponseTemplate::new(status)
                        .set_body_json(serde_json::json!({"ok": status == 200}))
                })
                .with_priority(1)
                .mount(&fixture.callbacks)
                .await;
            let workspace = tempdir().unwrap();
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut host = fixture.host(workspace.path(), Some(&cancel));
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            host.stream_event_tx = Some(tx.clone());
            host.last_bound_run_id = Some("root".into());
            let mut request = parallel_recall("owner", "single");
            request.run_id = "root".into();
            let mut batch = Box::pin(host.execute_tools_batch(vec![request]));
            let mut started = false;
            let mut release = None;
            while !started || release.is_none() {
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    tokio::select! {
                        _ = &mut batch => panic!("tool must start"),
                        event = rx.recv(), if !started => started = matches!(event, Some(chat_stream::StreamEvent::ToolStarted { .. })),
                        arrival = arrivals.recv(), if release.is_none() => release = Some(arrival.unwrap().1),
                    }
                }).await.unwrap();
            }
            tx.try_send(chat_stream::StreamEvent::SystemWarning("occupy".into()))
                .unwrap();
            release.take().unwrap().send(()).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    _ = callback_arrived.notified() => {},
                    _ = &mut batch => panic!("completion must wait for the live observer"),
                }
            })
            .await
            .expect("callback must post while the observer remains full");
            assert!(
                !cancel.is_cancelled(),
                "internal failure must not cancel the pending event"
            );
            assert!(matches!(
                rx.recv().await,
                Some(chat_stream::StreamEvent::SystemWarning(_))
            ));
            let mut finished = None;
            let completed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        event = rx.recv() => if let Some(chat_stream::StreamEvent::ToolCompleted {tool_use_id, ..}) = event {
                            break tool_use_id;
                        },
                        result = &mut batch, if finished.is_none() => finished = Some(result),
                    }
                }
            }).await.expect("completed fact must reach the resumed observer");
            assert_eq!(completed, "single");
            let results = match finished {
                Some(results) => results,
                None => tokio::time::timeout(std::time::Duration::from_secs(5), &mut batch)
                    .await
                    .unwrap(),
            };
            drop(batch);
            assert_eq!(results.len(), 1);
            if status == 403 {
                assert_eq!(
                    host.callback_failure.as_ref().unwrap().kind,
                    astra_core::ErrorKind::Unknown
                );
                assert!(cancel.is_cancelled());
            } else {
                assert!(host.callback_failure.is_none());
                assert!(!cancel.is_cancelled());
            }
        }
    }

    // This barrier needs two process-wide tool permits at the same time.
    #[serial_test::serial]
    #[tokio::test]
    async fn failed_callback_preserves_completions_for_backpressured_observer() {
        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(|request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                if body["request_id"] == "one" {
                    ResponseTemplate::new(403)
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true}))
                }
            })
            .with_priority(1)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        host.stream_event_tx = Some(tx.clone());
        host.last_bound_run_id = Some("root".into());
        let mut requests = vec![
            parallel_recall("owner", "one"),
            parallel_recall("owner", "two"),
        ];
        for request in &mut requests {
            request.run_id = "root".into();
        }
        let mut batch = Box::pin(host.execute_tools_batch(requests));
        let mut started = 0;
        let mut releases = Vec::new();
        while started < 2 || releases.len() < 2 {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::select! {
                    _ = &mut batch => panic!("tools must be running"),
                    event = rx.recv(), if started < 2 => {
                        if matches!(event, Some(chat_stream::StreamEvent::ToolStarted { .. })) { started += 1; }
                    },
                    arrival = arrivals.recv(), if releases.len() < 2 => releases.push(arrival.unwrap().1),
                }
            }).await.unwrap();
        }
        tx.try_send(chat_stream::StreamEvent::SystemWarning("occupy".into()))
            .unwrap();
        for release in releases {
            release.send(()).unwrap();
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), &mut batch)
                .await
                .is_err(),
            "completion must wait for the live observer, not be dropped on internal failure"
        );
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::SystemWarning(_))
        ));
        let mut completed = Vec::new();
        let mut finished = None;
        while completed.len() < 2 {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    event = rx.recv() => if let Some(chat_stream::StreamEvent::ToolCompleted {tool_use_id, ..}) = event {
                        completed.push(tool_use_id);
                    },
                    result = &mut batch, if finished.is_none() => finished = Some(result),
                }
            }).await.expect("all completion events must be delivered");
        }
        assert_eq!(completed, ["one", "two"]);
        let results = match finished {
            Some(results) => results,
            None => tokio::time::timeout(std::time::Duration::from_secs(5), &mut batch)
                .await
                .unwrap(),
        };
        drop(batch);
        assert_eq!(results.len(), 2);
        assert_eq!(
            host.callback_failure.as_ref().unwrap().kind,
            astra_core::ErrorKind::Unknown
        );
        assert!(cancel.is_cancelled());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn tool_callback_failure_settles_with_full_stderr() {
        const CHILD: &str = "ASTRA_TEST_PARALLEL_FULL_STDERR";
        if std::env::var_os(CHILD).is_none() {
            for mode in ["parallel-pipe", "parallel-pty", "single-pipe", "single-pty"] {
                let (stderr, keepalive) = if mode.ends_with("pty") {
                    let pty = nix::pty::openpty(None, None).unwrap();
                    (std::process::Stdio::from(pty.slave), Some(pty.master))
                } else {
                    (std::process::Stdio::piped(), None)
                };
                let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "cli::stream::stream_render::tests::tool_callback_failure_settles_with_full_stderr", "--nocapture"])
                    .env(CHILD, mode)
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::piped())
                    .stderr(stderr)
                    .spawn().unwrap();
                let started = std::time::Instant::now();
                loop {
                    if child.try_wait().unwrap().is_some() {
                        break;
                    }
                    if started.elapsed() > std::time::Duration::from_secs(20) {
                        child.kill().unwrap();
                        child.wait().unwrap();
                        panic!("parallel settlement blocked on full {mode} stderr");
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                let output = child.wait_with_output().unwrap();
                drop(keepalive);
                assert!(
                    output.status.success(),
                    "{mode} child failed: {}",
                    String::from_utf8_lossy(&output.stdout)
                );
                assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            }
            return;
        }
        use std::io::IsTerminal;
        let mode = std::env::var(CHILD).unwrap();
        assert_eq!(std::io::stderr().is_terminal(), mode.ends_with("pty"));
        let count = if mode.starts_with("single") { 1 } else { 6 };

        let (fixture, mut arrivals) = ParallelBatchFixture::new().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(|request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                if body["request_id"] == "tool-0" {
                    ResponseTemplate::new(403)
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true}))
                }
            })
            .with_priority(1)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = fixture.host(workspace.path(), Some(&cancel));
        host.edge.shared.render_policy = RenderPolicy::Stream;
        host.render().md = Some(streaming_md::StreamingMarkdown::new(80));
        let requests: Vec<_> = (0..count)
            .map(|i| parallel_recall("stderr", &format!("tool-{i}")))
            .collect();
        for request in &requests {
            host.on_server_tool_surface_admission(request).unwrap();
        }
        let mut batch = Box::pin(host.execute_tools_batch(requests));
        let mut releases = Vec::new();
        for _ in 0..count {
            let (_, release) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::select! {
                    _ = &mut batch => panic!("every tool must start before the pipe fills"),
                    arrival = arrivals.recv() => arrival.unwrap(),
                }
            })
            .await
            .unwrap();
            releases.push(release);
        }
        // SAFETY: stderr is this subprocess's pipe and flags are restored below.
        let flags = unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_GETFL) };
        assert!(flags >= 0);
        assert_eq!(
            unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let bytes = [120_u8; 8192];
        loop {
            // SAFETY: bytes is valid and stderr belongs to this subprocess.
            if unsafe { libc::write(libc::STDERR_FILENO, bytes.as_ptr().cast(), bytes.len()) } < 0 {
                assert_eq!(
                    std::io::Error::last_os_error().kind(),
                    std::io::ErrorKind::WouldBlock
                );
                break;
            }
        }
        // SAFETY: restore the saved descriptor flags.
        assert_eq!(
            unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_SETFL, flags) },
            0
        );
        for release in releases {
            release.send(()).unwrap();
        }
        let results = tokio::time::timeout(std::time::Duration::from_secs(10), batch)
            .await
            .expect("every started result and callback must settle");
        assert_eq!(results.len(), count);
        let failure = host
            .callback_failure
            .as_ref()
            .expect("typed callback failure");
        assert_eq!(failure.kind, astra_core::ErrorKind::Unknown);
        assert!(failure.message.contains("tool-0"));
        assert_eq!(
            fixture.callbacks.received_requests().await.unwrap().len(),
            count
        );
    }

    #[cfg(unix)]
    #[test]
    fn callback_failure_settles_with_a_full_stderr_pipe() {
        use std::io::{Read, Write};
        use std::os::{fd::OwnedFd, unix::net::UnixStream};
        let (reader, mut writer) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        loop {
            match writer.write(&[120; 8192]) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("fill stderr: {error}"),
            }
        }
        writer.set_nonblocking(false).unwrap();
        let stderr: OwnedFd = writer.into();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "cli::stream::stream_render::tests::edge_callback_rejections_stop_physical_stream_without_reposting", "--nocapture"])
            .stdin(std::process::Stdio::null()).stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::from(stderr)).spawn().unwrap();
        let started = std::time::Instant::now();
        let exit = loop {
            if let Some(exit) = child.try_wait().unwrap() {
                break exit;
            }
            if started.elapsed() > std::time::Duration::from_secs(15) {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("callback settlement blocked on stderr");
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        let mut output = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut output)
            .unwrap();
        drop(reader);
        assert!(exit.success(), "child test failed: {output}");
        assert!(
            output.contains("1 passed"),
            "the intended callback test must run: {output}"
        );
    }

    #[tokio::test]
    async fn callback_task_panic_retains_identity_and_acknowledgement_fact() {
        #[derive(Debug)]
        struct PanicBearer;
        impl astra_thin_client::client::BearerProvider for PanicBearer {
            fn token(
                &self,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<String, astra_thin_client::ThinClientError>,
            > {
                Box::pin(async { panic!("synthetic credential provider panic") })
            }
        }
        let workspace = tempdir().unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let target = super::EdgeCallbackTarget {
            api: astra_thin_client::ThinClient::new("http://127.0.0.1:1", None)
                .unwrap()
                .with_bearer_provider(std::sync::Arc::new(PanicBearer)),
            token: "token".into(),
            executor_id: "edge".into(),
            owner: None,
            cancel: None,
            status_tx: None,
            status_reported: None,
        };
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "child-run".into(),
                turn_chain_id: "turn".into(),
                request_id: "child-request".into(),
                edge_agent_id: "edge".into(),
                status: "completed".into(),
                output: "result".into(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        let mut tasks = tokio::task::JoinSet::new();
        target.spawn_result(
            &mut tasks,
            executor,
            queued_test_callback(
                "read_file",
                body,
                tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            ),
        );
        let (run_id, result, request_id) = tasks.join_next().await.unwrap().unwrap();
        assert_eq!(run_id, "child-run");
        assert_eq!(request_id, "child-request");
        let error = result.0.unwrap_err().to_string();
        assert!(error.contains("before acknowledgement"));
        assert!(error.contains("outcome is unknown"));

        let after_ack = super::settle_parallel_callback(
            async { Some((Ok(serde_json::Value::Null), None)) },
            || panic!("synthetic local bookkeeping panic"),
        )
        .await
        .0
        .unwrap_err()
        .to_string();
        assert!(after_ack.contains("server acknowledged"));
        assert!(!after_ack.contains("before acknowledgement"));
        let (fixture, _) = ParallelBatchFixture::new().await;
        let mut host = fixture.host(workspace.path(), None);
        host.record_tool_result_callback_failures(
            &[(
                "child-run".into(),
                "child-request".into(),
                astra_thin_client::ThinClientError::CallbackBookkeepingFailed("synthetic".into()),
            )],
            [],
        );
        let message = &host.callback_failure.as_ref().unwrap().message;
        assert!(message.contains("server acknowledged"));
        assert!(!message.contains("unacknowledged"));
        let interrupted = super::settle_parallel_callback(async { None }, || panic!("no ack"))
            .await
            .0
            .unwrap_err()
            .to_string();
        assert!(interrupted.contains("acknowledgement is unknown"));
    }

    #[tokio::test]
    async fn cancelled_batch_still_attempts_to_deliver_completed_results() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        let host = fixture.host(workspace.path(), Some(&cancel));
        let target = super::EdgeCallbackTarget {
            api: fixture.api.clone(),
            token: "tok".into(),
            executor_id: "edge-test".into(),
            owner: None,
            cancel: Some(cancel.clone()),
            status_tx: None,
            status_reported: None,
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut tasks = tokio::task::JoinSet::new();
        for id in ["one", "two"] {
            target.spawn_result(
                &mut tasks,
                host.executor.clone(),
                queued_test_callback(
                    "bash",
                    astra_thin_client::ToolResultRequest::new_with_hash(
                        astra_thin_client::ToolResultRequestParts {
                            session_id: "session".into(),
                            run_id: "run".into(),
                            turn_chain_id: "turn".into(),
                            request_id: id.into(),
                            edge_agent_id: "edge-test".into(),
                            status: "completed".into(),
                            output: format!("{id} executed"),
                            duration_ms: 1,
                            tool_result_fields: None,
                        },
                    ),
                    deadline,
                ),
            );
        }
        while let Some(result) = tasks.join_next().await {
            assert!(matches!(result.unwrap().1, (Ok(_), _)));
        }
        let requests = fixture.callbacks.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        for request in requests {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["status"], "completed");
            assert!(body["output"].as_str().unwrap().ends_with("executed"));
        }
    }

    #[tokio::test]
    async fn same_run_sibling_delivers_during_another_results_retry_backoff() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .and(wiremock::matchers::body_partial_json(
                serde_json::json!({"request_id":"one"}),
            ))
            .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "10"))
            .with_priority(1)
            .mount(&fixture.callbacks)
            .await;
        let workspace = tempdir().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let host = fixture.host(workspace.path(), Some(&cancel));
        let target = super::EdgeCallbackTarget {
            api: fixture.api.clone(),
            token: "tok".into(),
            executor_id: "edge-test".into(),
            owner: None,
            cancel: Some(cancel.clone()),
            status_tx: None,
            status_reported: None,
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut tasks = tokio::task::JoinSet::new();
        for id in ["one", "two"] {
            target.spawn_result(
                &mut tasks,
                host.executor.clone(),
                queued_test_callback(
                    "read_file",
                    astra_thin_client::ToolResultRequest::new_with_hash(
                        astra_thin_client::ToolResultRequestParts {
                            session_id: "session".into(),
                            run_id: "run".into(),
                            turn_chain_id: "turn".into(),
                            request_id: id.into(),
                            edge_agent_id: "edge-test".into(),
                            status: "completed".into(),
                            output: id.into(),
                            duration_ms: 1,
                            tool_result_fields: None,
                        },
                    ),
                    deadline,
                ),
            );
            if id == "one" {
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    while fixture
                        .callbacks
                        .received_requests()
                        .await
                        .unwrap()
                        .is_empty()
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the first result enters retry backoff");
            }
        }
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), tasks.join_next())
            .await
            .expect("the sibling must not wait for the retry backoff")
            .unwrap()
            .unwrap();
        assert!(matches!(first.1, (Ok(_), _)));
        let requests = fixture.callbacks.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            serde_json::from_slice::<Value>(&requests[0].body).unwrap()["request_id"],
            "one"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&requests[1].body).unwrap()["request_id"],
            "two"
        );
        cancel.cancel();
        assert!(tasks.join_next().await.unwrap().unwrap().1.0.is_err());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn transient_callback_failure_redelivers_observed_result_without_rerunning_tool() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let workspace = tempdir().unwrap();
        let file = workspace.path().join("source.txt");
        std::fs::write(&file, "original contents\n").unwrap();
        let attempts = std::sync::Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let changed_file = file.clone();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |_: &wiremock::Request| {
                if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::fs::write(&changed_file, "changed after execution\n").unwrap();
                    ResponseTemplate::new(500).set_body_string(r#"{"error_code":"database_error"}"#)
                } else {
                    ResponseTemplate::new(200)
                }
            })
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: Some(&cancel),
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let result = host
            .execute_tools_batch(vec![ToolBatchRequest {
                work_attribution: None,
                admitted_skill_names: None,
                session_id: "session".into(),
                run_id: "run".into(),
                turn_chain_id: "turn".into(),
                request_id: "read-once".into(),
                read_only_execution: false,
                execution_timeout_ms: 30_000,
                command_timeout_cap_ms: None,
                execution_deadline_unix_ms: 4_102_444_800_000,
                execution_deadline_at: tokio::time::Instant::now()
                    + std::time::Duration::from_millis(30_000),
                tool: "read_file".into(),
                args: serde_json::json!({"path": "source.txt"}),
            }])
            .await;
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].status, "completed");
        assert!(result[0].output.contains("original contents"));
        assert!(host.callback_failure.is_none());
        assert!(!cancel.is_cancelled());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].body, requests[1].body);
        assert_eq!(
            std::fs::read_to_string(file).unwrap(),
            "changed after execution\n"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn changed_late_session_identity_cancels_and_flushes_no_tool_or_journal_event() {
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let output = temp.path().join("must-not-exist.txt");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let first_session = format!("late-bind-first-{}", uuid::Uuid::new_v4());
        let second_session = format!("late-bind-second-{}", uuid::Uuid::new_v4());
        let request_lease =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(None)
                .unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: Some(&cancel),
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: Some(request_lease.clone()),
            },
            80,
            false,
        );

        let wire = format!(
            concat!(
                "data: {{\"type\":\"session_info\",\"session_id\":{first:?},",
                "\"run_id\":\"run-late-bind\"}}\n\n",
                "data: {{\"type\":\"session_info\",\"session_id\":{second:?},",
                "\"run_id\":\"run-late-bind\"}}\n\n",
                "data: {{\"type\":\"tool_request\",\"session_id\":{first:?},",
                "\"run_id\":\"run-late-bind\",\"turn_chain_id\":\"chain-late-bind\",",
                "\"request_id\":\"tool-must-not-run\",",
                "\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"command_timeout_cap_ms\":30000,\"execution_deadline_unix_ms\":4102444800000,\"tool\":\"write_file\",",
                "\"args\":{{\"path\":{output:?},\"content\":\"forbidden\"}}}}\n\n",
                "data: [DONE]\n\n"
            ),
            first = first_session,
            second = second_session,
            output = output,
        );
        let mut stream = futures_util::stream::iter(vec![Ok::<Vec<u8>, String>(wire.into_bytes())]);
        let (result, _abort) = super::consume_sse_stream_cancellable(
            &mut stream,
            &mut host,
            std::time::Duration::from_secs(1),
            Some(&cancel),
            None,
        )
        .await;

        assert!(
            !output.exists(),
            "identity failure must precede tool side effects"
        );
        assert!(result.tool_results.is_empty());
        assert!(result.approval_results.is_empty());
        assert!(cancel.is_cancelled());
        assert!(request_lease.failure().is_some());
        assert!(
            astra_services::session_journal::read_journal(&first_session)
                .unwrap_or_default()
                .is_empty(),
            "identity failure must not manufacture canonical journal events"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn approval_callback_failure_retains_exact_owner_and_closes_edge_work() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/approval/respond"))
            .respond_with(ResponseTemplate::new(500).set_body_string("callback unavailable"))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: Some(&cancel),
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let body = astra_thin_client::ApprovalRespondRequest {
            request_id: "approval-owner".to_string(),
            decision: astra_thin_client::ApprovalDecision::Allow,
            reason: None,
            session_id: "owner-session".to_string(),
            run_id: "owner-run".to_string(),
            tool_name: Some("bash".to_string()),
            approval_kind: Some(astra_thin_client::ApprovalKind::Explicit),
        };

        let result = host.post_approval_with_auth_retry(&body).await;

        assert!(result.is_err());
        assert_eq!(host.callback_failure_run_id.as_deref(), Some("owner-run"));
        assert!(host.should_abort_edge_work());
        assert!(cancel.is_cancelled());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_sse_host_mirrors_live_state_into_incremental_snapshot() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let incremental_state =
            std::sync::Arc::new(astra_turn_core::turn_event_sink::IncrementalTurnState::default());
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: Some(incremental_state.clone()),
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        host.on_accum_update(&ChatTurnSseAccum {
            session_id: Some("sess-live".to_string()),
            run_id: Some("run-live".to_string()),
            full_text: "partial answer".to_string(),
            prompt_tokens: 21,
            completion_tokens: 13,
            cache_read_tokens: 5,
            cache_creation_tokens: 3,
            has_usage: true,
            current_request_usage: Some(astra_turn_types::RequestTokenUsage {
                fresh_input_tokens: 21,
                cache_read_tokens: 5,
                cache_creation_tokens: 3,
                output_tokens: 13,
            }),
            ..Default::default()
        });
        // A rejected server request still has an exact owner before any
        // execution starts; unknown callbacks must not enter this snapshot.
        for (id, run) in [("child-rejected", "child-live"), ("tool-1", "run-live")] {
            let mut request =
                parallel_batch_request(run, id, "unavailable_tool", serde_json::json!({}));
            request.run_id = run.into();
            request.session_id = "sess-live".into();
            let error = host.on_server_tool_surface_admission(&request).unwrap_err();
            host.on_tool_result(
                &request.scoped_result(request.rejected_result(&request.args, error)),
            );
        }
        assert_eq!(incremental_state.snapshot().tool_call_records.len(), 1);
        incremental_state.replace_tool_records(Vec::new());
        incremental_state.replace_tools_used(Vec::new());
        let result = EdgeToolExecResult {
            work_attribution: None,
            execution_completion: None,
            request_id: "tool-1".to_string(),
            tool: "bash".to_string(),
            args: serde_json::json!({"command": "echo hi"}),
            output: "hi".to_string(),
            tool_result_fields: None,
            status: "completed".to_string(),
            duration_ms: 7,
        };
        let scoped = scoped_test_result(&host, &result);
        host.on_tool_result(&scoped);

        let snap = incremental_state.snapshot();
        assert_eq!(snap.session_id.as_deref(), Some("sess-live"));
        assert_eq!(snap.run_id.as_deref(), Some("run-live"));
        assert_eq!(snap.partial_text, "partial answer");
        assert_eq!(snap.prompt_tokens, 21);
        assert_eq!(snap.completion_tokens, 13);
        assert_eq!(snap.cache_read_tokens, 5);
        assert_eq!(snap.cache_creation_tokens, 3);
        assert_eq!(snap.tools_used, vec!["bash"]);
        assert_eq!(snap.tool_call_records.len(), 1);
        assert_eq!(
            snap.tool_call_records[0].tool_call_id.as_deref(),
            Some("tool-1")
        );
        assert_eq!(snap.tool_call_records[0].name, "bash");
        assert!(snap.tool_call_records[0].ok);
        assert_eq!(snap.tool_call_records[0].ms, 7);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cloud_approval_always_persists_benign_project_scope() {
        for (tool, detail, kind, queued) in [
            (
                "write_file",
                "src/main.rs",
                astra_thin_client::ApprovalKind::Standard,
                false,
            ),
            (
                "bash",
                "cargo test --lib",
                astra_thin_client::ApprovalKind::Explicit,
                true,
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/approval/respond"))
                .and(wiremock::matchers::body_partial_json(
                    serde_json::json!({"decision":"allow_session"}),
                ))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"queued":queued})),
                )
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
            let temp = tempdir().expect("tempdir");
            let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
            let mut pm =
                crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
            let (approval_tx, mut approval_rx) =
                tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(
                    chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY,
                );

            let later_detail = if tool == "bash" {
                format!(
                    "cd {} && cargo test -p astra-cli --lib",
                    temp.path().display()
                )
            } else {
                "tests/another.rs".to_string()
            };
            let args = if tool == "bash" {
                serde_json::json!({"command": later_detail})
            } else {
                serde_json::json!({"path": later_detail})
            };
            let decision = {
                let mut host = CliSseStreamHost::from_edge_ctx(
                    EdgeSseContext {
                        api: &api,
                        token: "tok",
                        executor_id: "edge-test",
                        executor,
                        render_policy: RenderPolicy::Stream,
                        perm_manager: Some(&mut pm),
                        cancel_token: None,
                        stream_event_tx: None,
                        stream_event_sink: None,
                        approval_request_tx: Some(approval_tx),
                        ask_user_request_tx: None,
                        skill_resolver: None,
                        compensate_non_file_on_failure: false,

                        incremental_state: None,
                        request_session_execution_lease: None,
                    },
                    80,
                    false,
                );
                let decision_fut = host.resolve_approval(
                    "approval",
                    tool,
                    kind,
                    Some("session"),
                    Some("run"),
                    Some(detail),
                    None,
                );
                let responder = async {
                    let mut request = approval_rx.recv().await.expect("approval request");
                    let outcome = request.outcome_rx.take().unwrap();
                    assert_eq!(
                        request.args[if tool == "bash" { "command" } else { "path" }].as_str(),
                        Some(detail),
                        "cloud approval card should carry command args for re-evaluation"
                    );
                    request
                        .response_tx
                        .send(chat_stream::ApprovalResponse::AlwaysAllow)
                        .expect("send response");
                    Some(outcome)
                };
                let (decision, outcome) = tokio::join!(decision_fut, responder);
                let mut outcome = outcome.expect("approval outcome receiver");
                if queued {
                    assert!(matches!(
                        outcome.try_recv(),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                    ));
                    assert!(host.cloud_pre_approved.is_empty());
                    assert!(!temp.path().join(".astra/permissions.json").exists());
                    host.on_accepted_sse_event(&serde_json::json!({
                        "type":"approval_resolved", "run_id":"run", "request_id":"approval",
                        "decision":"allow_session", "disposition":"resumed"
                    }))
                    .await
                    .unwrap();
                }
                assert_eq!(
                    tokio::time::timeout(std::time::Duration::from_secs(1), outcome)
                        .await
                        .expect("approval outcome must settle")
                        .unwrap(),
                    chat_stream::ApprovalOutcome::Confirmed
                );
                let second = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    host.resolve_cloud_approval_via_tui(tool, Some(&later_detail), None, kind),
                )
                .await
                .expect("the matching family must not prompt again");
                assert_eq!(
                    second.map(|approval| approval.decision),
                    Ok(astra_thin_client::ApprovalDecision::Allow)
                );
                assert!(matches!(
                    approval_rx.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ));
                decision
            };

            assert_eq!(decision.decision, if queued { "queued" } else { "allow" });

            let saved: crate::cli::permission_manager::PermissionSettings = serde_json::from_slice(
                &std::fs::read(temp.path().join(".astra/permissions.json"))
                    .expect("persisted project permission JSON"),
            )
            .expect("valid permission JSON");
            assert!(
                !saved.allow.is_empty(),
                "the real TUI response must persist a project rule"
            );
            if tool == "bash" {
                assert!(
                    saved
                        .allow
                        .iter()
                        .any(|rule| rule == r#"Bash(argv_prefix="cargo test", op="execute")"#),
                    "{saved:?}"
                );
                assert_eq!(
                    pm.preflight_cloud_approval_decision("bash", Some("cargo build"), kind, false),
                    None,
                    "a different command family must not inherit the grant"
                );
            }
            for quiet in [false, true] {
                assert_eq!(
                    pm.preflight_cloud_approval_decision(tool, Some(&later_detail), kind, quiet),
                    Some(astra_thin_client::ApprovalDecision::Allow)
                );
            }
            assert!(matches!(
                pm.check_nonblocking(tool, &args),
                crate::cli::permission_manager::GateOutcome::Allow
            ));
            let mut reloaded =
                crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
            if tool == "bash" {
                assert_eq!(
                    reloaded.preflight_cloud_approval_decision(
                        tool,
                        Some(&later_detail),
                        kind,
                        false
                    ),
                    None,
                    "a persistent rule cannot skip the explicit approval boundary after the session grant ends"
                );
            } else {
                assert!(matches!(
                    reloaded.check_nonblocking(tool, &args),
                    crate::cli::permission_manager::GateOutcome::Allow
                ));
            }
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn protected_write_approval_never_uses_auto_or_remembered_permission() {
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let temp = tempdir().unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
        pm.set_mode(crate::cli::permission_manager::PermissionMode::Auto);
        let (approval_tx, mut approval_rx) =
            tokio::sync::mpsc::channel(chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Stream,
                perm_manager: Some(&mut pm),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: Some(approval_tx),
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        for (response, expected) in [
            (
                chat_stream::ApprovalResponse::AllowOnce,
                astra_thin_client::ApprovalDecision::Allow,
            ),
            (
                chat_stream::ApprovalResponse::AlwaysAllow,
                astra_thin_client::ApprovalDecision::Deny,
            ),
        ] {
            let full_detail = format!("{} tail-of-reviewed-command", "long-command ".repeat(300));
            let decision = host.resolve_cloud_approval_via_tui(
                "bash",
                Some(&full_detail),
                Some("Protected write in /workspace"),
                astra_thin_client::ApprovalKind::ProtectedBashWrite,
            );
            let responder = async {
                let request = approval_rx.recv().await.expect("explicit prompt");
                let metadata = request.metadata.unwrap();
                assert!(metadata.unsafe_rule_shape);
                assert!(metadata.request_key.is_none());
                assert!(metadata.batch_group_key.is_none());
                assert!(
                    metadata
                        .review_details
                        .as_deref()
                        .unwrap()
                        .contains("tail-of-reviewed-command")
                );
                request.response_tx.send(response).unwrap();
            };
            let (decision, ()) = tokio::join!(decision, responder);
            assert_eq!(decision.map(|approval| approval.decision), Ok(expected));
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cloud_approval_always_sensitive_write_is_session_only() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/approval/respond"))
            .and(wiremock::matchers::body_partial_json(
                serde_json::json!({"decision":"allow_session"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
        let (approval_tx, mut approval_rx) =
            tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(
                chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY,
            );

        let decision = {
            let mut host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &api,
                    token: "tok",
                    executor_id: "edge-test",
                    executor,
                    render_policy: RenderPolicy::Stream,
                    perm_manager: Some(&mut pm),
                    cancel_token: None,
                    stream_event_tx: None,
                    stream_event_sink: None,
                    approval_request_tx: Some(approval_tx),
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,

                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );
            let decision_fut = host.resolve_approval(
                "approval",
                "write_file",
                astra_thin_client::ApprovalKind::Standard,
                Some("session"),
                Some("run"),
                Some(".env"),
                None,
            );
            let responder = async {
                let request = approval_rx.recv().await.expect("approval request");
                assert_eq!(
                    request.args["path"].as_str(),
                    Some(".env"),
                    "cloud approval card should carry command args for re-evaluation"
                );
                let metadata = request.metadata.as_ref().expect("approval metadata");
                assert!(
                    metadata.risk_tags.contains(
                        &astra_turn_core::permission::engine::RiskTag::WritesSensitiveFile
                    ),
                    "cloud approval card should carry sensitive-path risk metadata"
                );
                request
                    .response_tx
                    .send(chat_stream::ApprovalResponse::AlwaysAllow)
                    .expect("send response");
            };
            let (decision, ()) = tokio::join!(decision_fut, responder);
            decision
        };

        assert_eq!(decision.decision, "allow");

        let args = serde_json::json!({"path": ".env"});
        assert!(matches!(
            pm.check_nonblocking("write_file", &args),
            crate::cli::permission_manager::GateOutcome::Allow
        ));
        let saved = crate::cli::permission_manager::PermissionSettings::try_load(temp.path());
        assert!(saved.error.is_none(), "{saved:?}");
        assert!(
            saved.settings.allow.is_empty(),
            "session-only approval must not persist any project grant"
        );
        let mut reloaded =
            crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
        assert!(matches!(
            reloaded.check_nonblocking("write_file", &args),
            crate::cli::permission_manager::GateOutcome::NeedApproval { .. }
        ));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn explicit_cloud_approval_always_git_destructive_is_session_only() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/approval/respond"))
            .and(wiremock::matchers::body_partial_json(
                serde_json::json!({"decision":"allow_session"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let mut pm =
            crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
        let (approval_tx, mut approval_rx) =
            tokio::sync::mpsc::channel::<chat_stream::ApprovalRequest>(
                chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY,
            );
        let command = "git restore --staged --worktree crates/foo/src/lib.rs";

        let decision = {
            let mut host = CliSseStreamHost::from_edge_ctx(
                EdgeSseContext {
                    api: &api,
                    token: "tok",
                    executor_id: "edge-test",
                    executor,
                    render_policy: RenderPolicy::Stream,
                    perm_manager: Some(&mut pm),
                    cancel_token: None,
                    stream_event_tx: None,
                    stream_event_sink: None,
                    approval_request_tx: Some(approval_tx),
                    ask_user_request_tx: None,
                    skill_resolver: None,
                    compensate_non_file_on_failure: false,

                    incremental_state: None,
                    request_session_execution_lease: None,
                },
                80,
                false,
            );
            let decision_fut = host.resolve_approval(
                "approval",
                "bash",
                astra_thin_client::ApprovalKind::Explicit,
                Some("session"),
                Some("run"),
                Some(command),
                None,
            );
            let responder = async {
                let request = approval_rx.recv().await.expect("approval request");
                assert_eq!(
                    request.args["command"].as_str(),
                    Some(command),
                    "cloud approval card should carry command args for re-evaluation"
                );
                let metadata = request.metadata.as_ref().expect("approval metadata");
                assert!(
                    metadata
                        .risk_tags
                        .contains(&astra_turn_core::permission::engine::RiskTag::GitDestructive),
                    "cloud approval card should carry git-destructive risk metadata"
                );
                request
                    .response_tx
                    .send(chat_stream::ApprovalResponse::AlwaysAllow)
                    .expect("send response");
            };
            let (decision, ()) = tokio::join!(decision_fut, responder);
            decision
        };

        assert_eq!(decision.decision, "allow");
        assert_eq!(
            pm.preflight_cloud_approval_decision(
                "bash",
                Some(command),
                astra_thin_client::ApprovalKind::Explicit,
                false,
            ),
            Some(astra_thin_client::ApprovalDecision::Allow),
            "same-session explicit git Always should avoid re-prompting"
        );

        let saved = crate::cli::permission_manager::PermissionSettings::try_load(temp.path());
        assert!(saved.error.is_none(), "{saved:?}");
        assert!(
            saved.settings.allow.is_empty(),
            "session-only approval must not persist any project grant"
        );
        let mut reloaded =
            crate::cli::permission_manager::PermissionManager::with_project(false, temp.path());
        assert_eq!(
            reloaded.preflight_cloud_approval_decision(
                "bash",
                Some(command),
                astra_thin_client::ApprovalKind::Explicit,
                false,
            ),
            None,
            "explicit git Always must not persist across restarts"
        );
    }

    #[serial_test::serial]
    #[test]
    fn edge_auth_failure_detector_only_matches_http_401_api_errors() {
        let unauthorized = astra_thin_client::ThinClientError::Api {
            status: reqwest::StatusCode::UNAUTHORIZED,
            body: "expired".to_string(),
        };
        let forbidden = astra_thin_client::ThinClientError::Api {
            status: reqwest::StatusCode::FORBIDDEN,
            body: "forbidden".to_string(),
        };

        assert!(is_edge_auth_failure(&unauthorized));
        assert!(!is_edge_auth_failure(&forbidden));
    }

    #[tokio::test]
    async fn native_callback_uses_bound_token_without_proactive_rotation() {
        const CHILD: &str = "ASTRA_NATIVE_CALLBACK_BINDING_TEST";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "cli::stream::stream_render::tests::native_callback_uses_bound_token_without_proactive_rotation",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
            return;
        }
        use std::sync::atomic::{AtomicUsize, Ordering};
        let server = MockServer::start().await;
        let attempts = std::sync::Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        Mock::given(method("POST"))
            .and(path(astra_thin_client::paths::TOOLS_RESULT))
            .respond_with(move |_: &wiremock::Request| {
                if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(503)
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true}))
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let root = tempdir().unwrap();
        let store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("auth"));
        let mut session = crate::cli::native_auth::test_session();
        session.environment.astra_url = server.uri();
        // Still valid, but inside the proactive-refresh window.
        session.expires_at = astra_credentials::native::unix_now().unwrap() + 30;
        let (session, _) = store.publish(session).unwrap();
        let binding = crate::cli::native_auth::binding_for_test(store.clone(), session.clone());
        let _active = crate::cli::native_auth::install_active_for_test(binding.clone());
        let owner = crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot {
            owner_scope: astra_services::local_owner_scope(),
            profile_name: Some(binding.profile_name()),
            server_account_id: Some(session.astra_user_id.clone()),
            legacy_binding: None,
            native_binding: Some(binding),
        };
        let target = super::EdgeCallbackTarget {
            api: astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
            token: session.access_token.clone(),
            executor_id: "edge-test".into(),
            owner: Some(owner.clone()),
            cancel: None,
            status_tx: None,
            status_reported: None,
        };
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "run".into(),
                turn_chain_id: "turn".into(),
                request_id: "native-retry".into(),
                edge_agent_id: "edge-test".into(),
                status: "completed".into(),
                output: "already executed".into(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        let (result, refreshed) = target
            .post(
                &body,
                tokio::time::Instant::now() + std::time::Duration::from_secs(20),
            )
            .await;
        assert!(result.is_ok(), "{result:?}");
        assert!(refreshed.is_none());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].body, requests[1].body);
        assert!(requests.iter().all(|request| {
            request
                .headers
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap()
                == "Bearer test-access-a"
        }));

        let foreign = MockServer::start().await;
        let mut other_target = target.clone();
        other_target.api = astra_thin_client::ThinClient::new(&foreign.uri(), None).unwrap();
        assert!(other_target.bound_token(&owner).await.is_none());

        let auth_path = root.path().join("auth/auth.json");
        let mut state: Value = serde_json::from_slice(&std::fs::read(&auth_path).unwrap()).unwrap();
        state["sessions"][session.environment.key()]["refresh_pending"] = true.into();
        std::fs::write(&auth_path, serde_json::to_vec(&state).unwrap()).unwrap();
        assert!(target.bound_token(&owner).await.is_none());

        let mut replacement = session;
        replacement.subject = "different-account".into();
        replacement.astra_user_id = "different-user".into();
        store.publish(replacement).unwrap();
        assert!(target.bound_token(&owner).await.is_none());
    }

    #[serial_test::serial]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn edge_tool_result_401_refreshes_and_retries_without_terminal_auth_failure() {
        // 401 recovery is owned by the authenticated credential owner in both
        // admission shapes: an explicit --profile and the raw omitted-profile
        // value that still resolved the stored default profile at admission.
        edge_tool_result_401_refresh_acknowledges_once(Some("test"), "unchanged", false).await;
        edge_tool_result_401_refresh_acknowledges_once(None, "unchanged", false).await;
        edge_tool_result_401_refresh_acknowledges_once(None, "unchanged", true).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn edge_callback_refresh_respects_cancellation_deadline_and_owner_change() {
        edge_tool_result_401_refresh_acknowledges_once(None, "cancel_during_refresh", false).await;
        edge_tool_result_401_refresh_acknowledges_once(None, "refresh_timeout", false).await;
        edge_tool_result_401_refresh_acknowledges_once(None, "owner_during_refresh", false).await;
        edge_tool_result_401_refresh_acknowledges_once(None, "owner_during_refresh", true).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn edge_approval_retry_revalidates_ownership_before_replay() {
        edge_tool_result_401_refresh_acknowledges_once(None, "retry_unauthorized", true).await;
        edge_tool_result_401_refresh_acknowledges_once(None, "retry_superseded", true).await;
        edge_tool_result_401_refresh_acknowledges_once(None, "rotation_before_replay", true).await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn edge_callbacks_respect_profile_and_account_transitions() {
        for transition in [
            "current_profile",
            "replacement",
            "account",
            "logout",
            "proactive_refresh_failure",
        ] {
            edge_tool_result_401_refresh_acknowledges_once(None, transition, false).await;
            edge_tool_result_401_refresh_acknowledges_once(None, transition, true).await;
        }
    }

    #[allow(clippy::await_holding_lock)]
    async fn edge_tool_result_401_refresh_acknowledges_once(
        auth_profile: Option<&str>,
        transition: &str,
        approval: bool,
    ) {
        let _creds_guard = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "test",
            Some("user-id-1"),
        )
        .unwrap();

        let initial_token = if transition == "proactive_refresh_failure" {
            "eyJhbGciOiJub25lIn0.eyJleHAiOjF9.signature"
        } else {
            "expired-token"
        };
        let mut creds = CredentialsFile {
            current_profile: Some("test".to_string()),
            ..Default::default()
        };
        creds.profiles.insert(
            "test".to_string(),
            Profile {
                account_id: Some("user-id-1".to_string()),
                access_token: Some(initial_token.to_string()),
                refresh_token: Some("refresh-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).expect("save credentials");

        let callback_path = if approval {
            astra_thin_client::paths::APPROVAL_RESPOND
        } else {
            astra_thin_client::paths::TOOLS_RESULT
        };
        let rotate_before_replay = transition == "rotation_before_replay";
        let should_post = rotate_before_replay
            || matches!(
                transition,
                "unchanged" | "current_profile" | "retry_superseded"
            );
        let should_send_initial = should_post
            || matches!(
                transition,
                "cancel_during_refresh"
                    | "refresh_timeout"
                    | "owner_during_refresh"
                    | "retry_unauthorized"
            )
            || (!approval && transition == "proactive_refresh_failure");
        let refresh_started = std::sync::Arc::new(tokio::sync::Notify::new());
        let initial_post = std::sync::Arc::new(tokio::sync::Notify::new());
        let received = initial_post.clone();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(callback_path))
            .and(header("authorization", format!("Bearer {initial_token}")))
            .respond_with(move |_: &wiremock::Request| {
                if rotate_before_replay {
                    received.notify_one();
                    ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(90))
                } else {
                    ResponseTemplate::new(401)
                        .set_body_json(serde_json::json!({"error": "expired"}))
                }
            })
            .expect(if should_send_initial { 1 } else { 0 })
            .mount(&server)
            .await;
        let refresh_signal = refresh_started.clone();
        let refresh_status = if transition == "proactive_refresh_failure" {
            401
        } else {
            200
        };
        let refresh_delay = match transition {
            "cancel_during_refresh" => std::time::Duration::from_secs(3),
            "refresh_timeout" => std::time::Duration::from_secs(2),
            "owner_during_refresh" => std::time::Duration::from_millis(500),
            _ => std::time::Duration::ZERO,
        };
        Mock::given(method("POST"))
            .and(path(astra_thin_client::paths::AUTH_REFRESH))
            .respond_with(move |_: &wiremock::Request| {
                refresh_signal.notify_one();
                ResponseTemplate::new(refresh_status)
                    .set_body_json(serde_json::json!({
                        "user_id": "user-id-1",
                        "access_token": "fresh-token",
                        "refresh_token": "fresh-refresh-token"
                    }))
                    .set_delay(refresh_delay)
            })
            .expect(
                if should_send_initial || transition == "proactive_refresh_failure" {
                    1
                } else {
                    0
                },
            )
            .mount(&server)
            .await;
        let fresh_response = match transition {
            "retry_unauthorized" => ResponseTemplate::new(401),
            "retry_superseded" => ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error_code": astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE
            })),
            _ => ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})),
        };
        Mock::given(method("POST"))
            .and(path(callback_path))
            .and(header("authorization", "Bearer fresh-token"))
            .respond_with(fresh_response)
            .expect(if should_post || transition == "retry_unauthorized" {
                1
            } else {
                0
            })
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(server.uri().as_str(), None).expect("client");
        let workspace = tempdir().expect("workspace");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let parent_cancel = tokio_util::sync::CancellationToken::new();
        let physical_cancel = parent_cancel.child_token();
        let ctx = EdgeSseContext {
            api: &api,
            token: initial_token,
            executor_id: "edge-test",
            executor,
            render_policy: RenderPolicy::Silent,
            perm_manager: None,
            cancel_token: Some(&physical_cancel),
            stream_event_tx: None,
            stream_event_sink: None,
            approval_request_tx: None,
            ask_user_request_tx: None,
            skill_resolver: None,
            compensate_non_file_on_failure: false,

            incremental_state: None,
            request_session_execution_lease: None,
        };
        let auth_owner = crate::cli::session::session_runtime::capture_admitted_auth_owner(
            &api,
            auth_profile,
            initial_token,
        )
        .await;
        assert!(auth_owner.is_some());
        match transition {
            "current_profile" => creds.current_profile = Some("unrelated-profile".into()),
            "replacement" => {
                creds.profiles.get_mut("test").unwrap().access_token = Some("unknown-login".into())
            }
            "account" => {
                creds.profiles.get_mut("test").unwrap().account_id = Some("other-account".into())
            }
            "logout" => {
                creds.profiles.remove("test");
            }
            _ => (),
        }
        save_credentials(&creds).unwrap();
        let mut host = CliSseStreamHost::from_edge_ctx_with_auth(ctx, 80, false, auth_owner);
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "test-session".to_string(),
                run_id: "test-run".to_string(),
                turn_chain_id: "test-chain".to_string(),
                request_id: "req-1".to_string(),
                edge_agent_id: "test-agent".to_string(),
                status: "completed".to_string(),
                output: "done".to_string(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );

        let posted = if approval {
            let approval_body = astra_thin_client::ApprovalRespondRequest {
                request_id: "approval-1".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "test-session".into(),
                run_id: "test-run".into(),
                tool_name: Some("read_file".into()),
                approval_kind: None,
            };
            let result = {
                let owner = host.owner_auth_snapshot.clone().unwrap();
                let post = host.post_approval_with_auth_retry(&approval_body);
                tokio::pin!(post);
                if rotate_before_replay {
                    tokio::select! {
                        _ = initial_post.notified() => {},
                        result = &mut post => panic!("approval ended before credential rotation: {result:?}"),
                    }
                    let token = crate::cli::session::session_runtime::owner_access_token(
                        &api,
                        &owner,
                        Some(initial_token),
                    )
                    .await;
                    assert_eq!(token.as_deref(), Some("fresh-token"));
                    // Lose the first receipt after the new credential is available.
                    tokio::time::pause();
                    tokio::time::advance(std::time::Duration::from_secs(31)).await;
                    tokio::time::resume();
                }
                if transition == "owner_during_refresh" {
                    tokio::select! {
                        _ = refresh_started.notified() => {},
                        _ = &mut post => panic!("refresh must begin under the original owner"),
                    }
                    crate::cli::cli_config::cli_utils::install_cli_profile_identity(
                        "other-profile",
                        Some("other-user".into()),
                    )
                    .unwrap();
                }
                post.await
            };
            if transition == "owner_during_refresh" {
                let error = result.as_ref().expect_err("changed owner cannot retry");
                assert!(
                    matches!(
                        error,
                        PostApprovalError::TerminalAuthFailure {
                            previous: astra_thin_client::ThinClientError::CallbackOwnerUnconfirmedAfterAttempt(previous),
                            retry: None,
                        } if matches!(previous.as_ref(), astra_thin_client::ThinClientError::Api { status, .. }
                            if *status == reqwest::StatusCode::UNAUTHORIZED)
                    ),
                    "{error:?}"
                );
                let error = error.to_string();
                assert!(error.contains("401"), "{error}");
                assert!(error.contains("original authenticated owner"), "{error}");
                assert!(!error.contains(initial_token), "{error}");
            }
            if transition == "retry_unauthorized" {
                assert!(matches!(
                    result.as_ref().expect_err("the retry also failed"),
                    PostApprovalError::TerminalAuthFailure {
                        previous: astra_thin_client::ThinClientError::Api { status: first, .. },
                        retry: Some(astra_thin_client::ThinClientError::Api { status: second, .. }),
                    } if *first == reqwest::StatusCode::UNAUTHORIZED
                        && *second == reqwest::StatusCode::UNAUTHORIZED
                ));
            }
            if transition == "retry_superseded" {
                assert!(matches!(result, Err(PostApprovalError::Superseded)));
                assert!(host.approval_was_superseded("test-run", "approval-1"));
                assert!(host.callback_failure.is_none());
                assert!(!durable_allow_was_acknowledged(&result));
                true
            } else {
                result.is_ok()
            }
        } else if transition == "cancel_during_refresh" {
            let post = host.post_tool_result_with_auth_retry(&body, None);
            tokio::pin!(post);
            tokio::select! {
                _ = refresh_started.notified() => physical_cancel.cancel(),
                _ = &mut post => panic!("refresh must remain in flight until cancellation"),
            }
            tokio::time::timeout(std::time::Duration::from_secs(1), &mut post)
                .await
                .expect("cancellation must preserve the 401 without waiting for refresh")
                .is_ok()
        } else if transition == "owner_during_refresh" {
            let post = host.post_tool_result_with_auth_retry(&body, None);
            tokio::pin!(post);
            tokio::select! {
                _ = refresh_started.notified() => {},
                _ = &mut post => panic!("refresh must begin under the original owner"),
            }
            crate::cli::cli_config::cli_utils::install_cli_profile_identity(
                "other-profile",
                Some("other-user".into()),
            )
            .unwrap();
            post.await.is_ok()
        } else if transition == "refresh_timeout" {
            let target = super::EdgeCallbackTarget {
                api: api.clone().without_bearer_provider(),
                token: initial_token.into(),
                executor_id: "edge-test".into(),
                owner: host.owner_auth_snapshot.clone(),
                cancel: Some(physical_cancel.clone()),
                status_tx: None,
                status_reported: None,
            };
            let (result, _) = target
                .post(
                    &body,
                    tokio::time::Instant::now() + std::time::Duration::from_secs(1),
                )
                .await;
            let error = result.expect_err("refresh exceeds callback deadline");
            assert!(
                is_edge_auth_failure(&error),
                "retain the observed 401: {error:?}"
            );
            let details = super::edge_callback_error_details(&error);
            assert!(details.contains("401"));
            assert!(details.contains("refresh did not settle"));
            host.record_tool_result_callback_failures(
                &[(body.run_id.clone(), body.request_id.clone(), error)],
                [],
            );
            let message = &host.callback_failure.as_ref().unwrap().message;
            assert!(message.contains("req-1"));
            assert!(message.contains("refresh did not settle"));
            false
        } else {
            host.post_tool_result_with_auth_retry(&body, None)
                .await
                .is_ok()
        };

        assert_eq!(posted, should_post);
        if matches!(transition, "cancel_during_refresh" | "refresh_timeout") {
            assert!(host.auth_failure);
            let message = &host.callback_failure.as_ref().unwrap().message;
            assert!(message.contains("req-1"));
            assert!(message.contains("401"));
            assert!(physical_cancel.is_cancelled());
            assert!(!parent_cancel.is_cancelled());
            // Refresh settlement owns the rotation after this callback stops waiting.
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let saved = crate::cli::cli_config::cli_utils::load_credentials();
                    if saved
                        .profiles
                        .get("test")
                        .and_then(|profile| profile.refresh_token.as_deref())
                        == Some("fresh-refresh-token")
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("refresh settlement must retain ownership");
            assert_eq!(server.received_requests().await.unwrap().len(), 2);
            return;
        }
        if !should_post {
            assert!(host.auth_failure);
            if transition == "owner_during_refresh" {
                let message = &host.callback_failure.as_ref().unwrap().message;
                assert!(message.contains("401"), "{message}");
                assert!(
                    message.contains("original authenticated owner"),
                    "{message}"
                );
            }
            let mut held_open_peer = futures_util::stream::pending::<Result<Vec<u8>, String>>();
            let (_, abort) = tokio::time::timeout(
                std::time::Duration::from_millis(200),
                super::consume_sse_stream_cancellable(
                    &mut held_open_peer,
                    &mut host,
                    std::time::Duration::from_secs(300),
                    Some(&physical_cancel),
                    None,
                ),
            )
            .await
            .expect("owner rejection must wake the physical reader before idle timeout");
            assert!(abort.is_some());
            assert!(physical_cancel.is_cancelled());
            assert!(!parent_cancel.is_cancelled());
            assert_eq!(host.callback_failure_run_id.as_deref(), Some("test-run"));
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                usize::from(transition == "proactive_refresh_failure")
                    + usize::from(!approval && transition == "proactive_refresh_failure")
                    + 2 * usize::from(transition == "owner_during_refresh")
                    + 3 * usize::from(transition == "retry_unauthorized")
            );
            return;
        }
        assert!(!host.auth_failure);
        assert!(!physical_cancel.is_cancelled());
        assert!(!parent_cancel.is_cancelled());
        assert_eq!(host.token, "fresh-token");
        let posts: Vec<_> = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.url.path() == callback_path)
            .collect();
        assert_eq!(posts.len(), 2);
        assert_eq!(
            posts[0].body, posts[1].body,
            "refresh only reposts the identical result and hash"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn edge_tool_result_refresh_failure_returns_terminal_auth_error() {
        let _creds_guard = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "test",
            Some("user-id-1"),
        )
        .unwrap();

        let mut creds = CredentialsFile {
            current_profile: Some("test".to_string()),
            ..Default::default()
        };
        creds.profiles.insert(
            "test".to_string(),
            Profile {
                account_id: Some("user-id-1".to_string()),
                access_token: Some("expired-token".to_string()),
                refresh_token: Some("refresh-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).expect("save credentials");

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(astra_thin_client::paths::TOOLS_RESULT))
            .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": "expired"
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(astra_thin_client::paths::AUTH_REFRESH))
            .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": "refresh-expired"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(server.uri().as_str(), None).expect("client");
        let workspace = tempdir().expect("workspace");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(workspace.path()));
        let ctx = EdgeSseContext {
            api: &api,
            token: "expired-token",
            executor_id: "edge-test",
            executor,
            render_policy: RenderPolicy::Silent,
            perm_manager: None,
            cancel_token: None,
            stream_event_tx: None,
            stream_event_sink: None,
            approval_request_tx: None,
            ask_user_request_tx: None,
            skill_resolver: None,
            compensate_non_file_on_failure: false,

            incremental_state: None,
            request_session_execution_lease: None,
        };
        let auth_owner = crate::cli::session::session_runtime::capture_admitted_auth_owner(
            &api,
            Some("test"),
            "expired-token",
        )
        .await;
        let mut host = CliSseStreamHost::from_edge_ctx_with_auth(ctx, 80, false, auth_owner);
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "test-session".to_string(),
                run_id: "test-run".to_string(),
                turn_chain_id: "test-chain".to_string(),
                request_id: "req-1".to_string(),
                edge_agent_id: "test-agent".to_string(),
                status: "completed".to_string(),
                output: "done".to_string(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );

        let err = host
            .post_tool_result_with_auth_retry(&body, None)
            .await
            .expect_err("terminal auth failure");

        assert_eq!(err, PostToolResultError::AuthRefreshFailed);
        assert!(err.is_terminal_auth());
        assert!(host.auth_failure);
    }

    fn boundary_events(session_id: &str) -> Vec<JournalEvent> {
        session_journal::read_journal(session_id)
            .expect("read journal")
            .into_iter()
            .filter(|event| {
                matches!(
                    event.event_type,
                    JournalEventType::ExecutionBoundaryOpened
                        | JournalEventType::ExecutionBoundaryCommitted
                        | JournalEventType::ExecutionBoundaryAborted
                )
            })
            .collect()
    }

    fn boundary_metadata(event: &JournalEvent) -> &Value {
        event
            .metadata
            .as_ref()
            .and_then(|meta| meta.get("execution_boundary"))
            .expect("execution boundary metadata")
    }

    fn sse(event_type: &str, extra: &str) -> String {
        format!("data: {{\"type\":\"{event_type}\"{extra}}}\n\n")
    }

    /// Longer than any realistic `path_budget` from `format_tool_description` (even on very wide
    /// terminals), so `shorten_path` always produces a `.../` prefix in tests.
    fn path_longer_than_any_sane_terminal_budget() -> String {
        let mut p = String::from("/");
        for i in 0..1200 {
            p.push_str("dir");
            p.push_str(&i.to_string());
            p.push('/');
        }
        p.push_str("src/lib.rs");
        p
    }

    #[test]
    fn tool_completion_icon_ok_cases() {
        // grep: substring "warning" in a match line is NOT a warning
        let (_, w) = tool_completion_icon(
            "grep",
            "completed",
            r#"crates/x/src/lib.rs:42:    tracing::warn!("⚠ WARNING: retry");"#,
            50,
        );
        assert!(
            !w,
            "grep output must not warn just because a match line contains the substring"
        );
        // glob: no files found is ok
        assert!(!tool_completion_icon("glob", "completed", "No files found", 50).1);
        // grep: no matches is ok
        assert!(!tool_completion_icon("grep", "completed", "No matches found", 50).1);
        // grep: empty stdout is ok
        assert!(
            !tool_completion_icon("grep", "completed", "", 50).1,
            "empty grep result must not be a warning when status is ok"
        );
        // glob: empty stdout is ok
        assert!(!tool_completion_icon("glob", "completed", "", 50).1);
        // bash: compiler warning lines are not a completion warning
        let out = "warning: unused variable\n --> src/lib.rs:1:5\n\nwarning: another\n";
        assert!(
            !tool_completion_icon("bash", "completed", out, 50).1,
            "stdout may contain compiler warning: lines; do not treat as completion warning"
        );
    }

    #[test]
    fn tool_completion_icon_warn_and_error() {
        // platform banner line is a warning
        assert!(
            tool_completion_icon(
                "read_file",
                "completed",
                "\n\n⚠ WARNING: This file has been read 4+ times this session.",
                10
            )
            .1
        );
        // read_file empty still warns
        assert!(tool_completion_icon("read_file", "completed", "", 50).1);
        // non-completed status is error
        let (icon, w) = tool_completion_icon("bash", "failed", "Permission denied", 50);
        assert_eq!(icon, theme::icon_err());
        assert!(!w);
    }

    /// `dispatch_turn_event_block` with `quiet` must still fill the shared runtime accumulator.
    #[test]
    fn dispatch_quiet_wires_runtime_accumulator() {
        let mut r = TurnResult::new();
        let mut s = StreamRenderState::new();
        let block = format!(
            "{}{}",
            sse("text_delta", ",\"content\":\"hello \""),
            sse("text_delta", ",\"content\":\"world\""),
        );
        dispatch_turn_event_block(&block, &mut r, &mut s, RenderPolicy::Silent, &mut vec![]);
        assert_eq!(r.full_text, "hello world");
    }

    #[test]
    fn tool_request_enqueues_pending() {
        let mut r = TurnResult::new();
        let mut s = StreamRenderState::new();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"tool_request\",\"session_id\":\"test-session\",\"run_id\":\"test-run\",\"turn_chain_id\":\"test-chain\",\"request_id\":\"tr-1\",\"schema_admitted_by_server\":true,\"execution_timeout_ms\":300000,\"command_timeout_cap_ms\":30000,\"execution_deadline_unix_ms\":4102444800000,\"tool\":\"bash\",\"args\":{\"command\":\"echo x\"}}\n\n";
        dispatch_turn_event_block(block, &mut r, &mut s, RenderPolicy::Silent, &mut pending);
        assert_eq!(pending.len(), 1);
        match &pending[0] {
            ChatTurnEdgePending::ToolRequest {
                request_id,
                tool,
                args,
                ..
            } => {
                assert_eq!(request_id, "tr-1");
                assert_eq!(tool, "bash");
                assert_eq!(args["command"], "echo x");
            }
            _ => panic!("expected ToolRequest"),
        }
    }

    #[test]
    fn approval_required_enqueues_pending() {
        let mut r = TurnResult::new();
        let mut s = StreamRenderState::new();
        let mut pending = Vec::new();
        let block = "data: {\"type\":\"approval_required\",\"request_id\":\"ap-1\",\"tool\":\"write_file\",\"approval_kind\":\"standard\",\"path\":\"src/x.rs\",\"detail\":\"src/x.rs\"}\n\n";
        dispatch_turn_event_block(block, &mut r, &mut s, RenderPolicy::Silent, &mut pending);
        assert_eq!(pending.len(), 1);
        match &pending[0] {
            ChatTurnEdgePending::ApprovalRequired {
                request_id,
                tool,
                approval_kind,
                detail,
                ..
            } => {
                assert_eq!(request_id, "ap-1");
                assert_eq!(tool, "write_file");
                assert_eq!(*approval_kind, astra_thin_client::ApprovalKind::Standard);
                assert_eq!(detail.as_deref(), Some("src/x.rs"));
            }
            _ => panic!("expected ApprovalRequired"),
        }
    }

    // ── Regression: intermediate draft text must not leak ─────────────

    #[test]
    fn final_text_cleanup_strips_xml_tags() {
        // reflect tags
        let mut text = "before\n<reflect>hidden</reflect>\nafter".to_string();
        streaming_md::strip_xml_tags_inplace(&mut text);
        assert_eq!(text, "before\nafter");

        // think tags
        let mut text2 = "before\n<think>\nlong thinking block\n</think>\nafter".to_string();
        streaming_md::strip_xml_tags_inplace(&mut text2);
        assert_eq!(text2, "before\nafter");
    }

    // ── Line tracking ────────────────────────────────────────────────

    #[test]
    fn track_line_counting() {
        // count newlines
        let mut s = StreamRenderState::new();
        s.track_output("hello\nworld\n");
        assert_eq!(s.lines_written, 2);

        // count wraps
        let mut s2 = StreamRenderState::with_term_width(10, false, false);
        s2.track_output("12345678901234567890");
        assert_eq!(s2.lines_written, 2);

        // eprintln increments
        let mut s3 = StreamRenderState::new();
        s3.track_eprintln();
        s3.track_eprintln();
        assert_eq!(s3.lines_written, 2);

        // mixed stdout/stderr
        let mut s4 = StreamRenderState::with_term_width(80, false, false);
        s4.track_eprintln(); // ● Thought for 1.4s
        s4.track_output("Let me review the code\n"); // text_delta
        s4.track_eprintln(); // ⚡ tool_request: bash
        assert_eq!(s4.lines_written, 3);
    }

    // ── Regression: stderr tool-done lines must be tracked in lines_written ──
    //
    // When tool completion output (e.g. "✓ Git diff …") goes to stderr via
    // `tool_done_inline`, those lines occupy terminal rows. If they are NOT
    // tracked in `lines_written`, subsequent `MoveUp(lines_written)` will
    // move the cursor too few rows, leaving residual text on screen — the
    // "text leakage" bug.
    //
    // The fix: both `tool_done` (md-mode branch) and `tool_done_inline`
    // now increment `lines_written` for stderr output lines.

    #[test]
    fn tool_done_tracks_stderr_lines() {
        // inline mode
        let mut s = StreamRenderState::with_term_width(80, false, false);
        s.track_output("Draft review text\n");
        assert_eq!(s.lines_written, 1);
        s.tool_done_inline("bash", &serde_json::json!({}), "completed", 100, "done");
        assert!(
            s.lines_written >= 2,
            "lines_written should account for stderr"
        );
        assert!(s.stderr_lines >= 1, "stderr_lines should be incremented");

        // md mode
        let mut s2 = StreamRenderState::with_term_width(80, true, false);
        s2.track_output("Intermediate draft\n");
        assert_eq!(s2.lines_written, 1);
        s2.tool_done(0, "bash", &serde_json::json!({}), "completed", 100, "done");
        assert!(
            s2.lines_written >= 2,
            "md mode should still track lines_written"
        );
    }

    #[test]
    fn sandbox_denied_outcome_does_not_trust_untyped_output() {
        let mut outcome = crate::edge_tools::ToolExecutionOutcome::error(
            "SANDBOX_DENIED: Path '/tmp/out.md' is outside the project directory '/tmp/project'; sandbox approval is required for this external path."
                .to_string(),
        );

        assert!(normalize_sandbox_denied_outcome(&mut outcome).is_none());
        assert!(outcome.output.starts_with("SANDBOX_DENIED:"));
    }

    #[test]
    fn sandbox_denied_outcome_normalizes_metadata_only_result() {
        let mut fields = crate::sandbox_retry::sandbox_denied_tool_result_fields(
            "Path '/tmp/out.md' is outside the project directory '/tmp/project'; sandbox approval is required for this external path.",
        );
        astra_tools::execution_outcome::insert_not_executed_fact(&mut fields);
        let mut outcome = crate::edge_tools::ToolExecutionOutcome {
            sandbox_approval_scope: None,
            output: "Error: operation blocked by local policy".to_string(),
            tool_result_fields: Some(fields),
            is_error: true,
        };

        let message = normalize_sandbox_denied_outcome(&mut outcome).expect("sandbox denial");

        assert_eq!(
            outcome.output,
            "Error: Path '/tmp/out.md' is outside the project directory '/tmp/project'; sandbox approval is required for this external path."
        );
        assert_eq!(
            message,
            "Path '/tmp/out.md' is outside the project directory '/tmp/project'; sandbox approval is required for this external path."
        );
    }

    #[test]
    fn sandbox_retry_rejects_success_or_possible_effects() {
        for (is_error, started, fact, effects) in [
            (false, false, "not_executed", false),
            (true, true, "executed", true),
            (true, true, "unknown", true),
            (true, false, "unknown", true),
        ] {
            let mut fields = crate::sandbox_retry::sandbox_denied_tool_result_fields("outside");
            fields.insert("execution_started".into(), serde_json::json!(started));
            fields.insert("execution_fact".into(), serde_json::json!(fact));
            fields.insert("side_effects_maybe".into(), serde_json::json!(effects));
            let mut outcome = crate::edge_tools::ToolExecutionOutcome {
                sandbox_approval_scope: None,
                output: "SANDBOX_DENIED: ordinary output".into(),
                tool_result_fields: Some(fields),
                is_error,
            };
            assert!(normalize_sandbox_denied_outcome(&mut outcome).is_none());
            assert_eq!(outcome.output, "SANDBOX_DENIED: ordinary output");
            assert_eq!(outcome.is_error, is_error);
        }
        let mut fields = crate::sandbox_retry::sandbox_denied_tool_result_fields("outside");
        astra_tools::execution_outcome::insert_not_executed_fact(&mut fields);
        fields.insert("executed".into(), Value::Null);
        let mut outcome = crate::edge_tools::ToolExecutionOutcome {
            sandbox_approval_scope: None,
            output: "Error: outside".into(),
            tool_result_fields: Some(fields),
            is_error: true,
        };
        assert!(normalize_sandbox_denied_outcome(&mut outcome).is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn successful_shell_output_cannot_trigger_sandbox_retry() {
        let dir = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(dir.path());
        let mut outcome = executor
            .execute_with_metadata(
                "bash",
                &serde_json::json!({
                    "command": "printf 'SANDBOX_DENIED: ordinary output'"
                }),
            )
            .await;
        assert!(!outcome.is_error, "{outcome:?}");
        assert!(outcome.output.contains("SANDBOX_DENIED: ordinary output"));
        assert!(normalize_sandbox_denied_outcome(&mut outcome).is_none());
        assert!(!outcome.is_error);
    }

    #[tokio::test]
    async fn file_tool_sandbox_denials_keep_source_evidence_for_approval() {
        let dir = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(dir.path());
        for (tool, args) in [
            ("list_dir", serde_json::json!({"path":"/var/astra-outside"})),
            (
                "grep",
                serde_json::json!({"path":"/var/astra-outside", "pattern":"x"}),
            ),
            (
                "display_sixel",
                serde_json::json!({"path":"/var/astra-outside"}),
            ),
        ] {
            let mut outcome = executor.execute_with_metadata(tool, &args).await;
            assert!(outcome.is_error, "{tool}: {outcome:?}");
            assert!(
                normalize_sandbox_denied_outcome(&mut outcome).is_some(),
                "{tool}: {outcome:?}"
            );
            assert_eq!(
                outcome.tool_result_fields.unwrap()["execution_fact"],
                "not_executed"
            );
        }
    }

    // ── Partial tag detection ────────────────────────────────────────

    #[test]
    fn could_become_suppressed_tag() {
        use crate::cli::stream::streaming_md::could_become_suppressed_tag;
        // known prefixes match
        for p in &[
            "<",
            "</",
            "<t",
            "<th",
            "<thi",
            "<thin",
            "<think",
            "</think",
            "<r",
            "<ref",
            "</reflect",
        ] {
            assert!(could_become_suppressed_tag(p));
        }
        // other tags rejected
        for p in &["<co", "<p", "<div", "<span", "</code", "<a", "<b"] {
            assert!(!could_become_suppressed_tag(p));
        }
    }

    #[test]
    fn colored_string_equality() {
        use crossterm::style::Stylize;
        // Verify that .dim() produces consistent output for comparison
        let s1 = format!("  {} {}", "◇".dim(), "test".dim());
        let s2 = format!("  {} {}", "◇".dim(), "test".dim());
        assert_eq!(s1, s2, "colored strings should be equal");
    }

    #[test]
    fn extract_cli_diff() {
        // from write_file JSON
        let diff_body = "--- a/x.js\n+++ b/x.js\n@@ -1,1 +1,1 @@\n-old\n+new\n";
        let out = serde_json::json!({
            "success": true,
            "bytes_written": 3u32,
            "path": "/tmp/x.js",
            "_cli_unified_diff": diff_body,
        })
        .to_string();
        let got = extract_cli_diff_block(&out).expect("diff");
        assert_eq!(got.as_ref(), diff_body);

        // sentinel wrapped
        let embedded = "+++ b/f\n+ok\n";
        let out2 = format!("<<<ASTRA_UNIFIED_DIFF>>>{embedded}<<<END_ASTRA_UNIFIED_DIFF>>>");
        let got2 = extract_cli_diff_block(&out2).expect("diff");
        assert_eq!(got2.as_ref(), embedded.trim());
    }

    // ── style_tool_description tests ──

    #[test]
    fn test_style_tool_description() {
        const CHILD: &str = "ASTRA_TEST_STYLED_DESCRIPTION";
        if std::env::var_os(CHILD).is_none() {
            let name = format!(
                "{}::test_style_tool_description",
                module_path!().split_once("::").unwrap().1
            );
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &name, "--nocapture"])
                .env(CHILD, "1")
                .env_remove("NO_COLOR")
                .output()
                .unwrap();
            assert!(result.status.success(), "{result:?}");
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
            return;
        }
        // skill
        let s = style_tool_description("skill", "Running skill: code-review");
        assert!(s.contains("code-review"));
        assert!(s.contains("Running skill"));
        assert_ne!(s, "Running skill: code-review");
        // mcp
        let s = style_tool_description("mcp_github_search", "MCP github search");
        assert!(s.contains("search"));
        assert!(s.contains("MCP"));
        assert_ne!(s, "MCP github search");
        // read_file
        let s = style_tool_description("read_file", "Reading: src/main.rs");
        assert!(s.contains("src/main.rs"));
        assert!(s.contains("Reading:"));
        assert_ne!(s, "Reading: src/main.rs");
        // bash
        let s = style_tool_description("bash", "$ echo hello");
        assert!(s.contains("echo hello"));
        assert!(s.contains("$"));
        assert_ne!(s, "$ echo hello");
        // shell_exec matches bash style
        let s = style_tool_description("shell_exec", "$ cargo test -p astra-cli");
        assert!(s.contains("cargo test"));
        assert_ne!(s, "$ cargo test -p astra-cli");
    }

    // ── Skill/MCP format_tool_description tests ──

    #[test]
    fn memory_completion_reports_receipts_without_private_text() {
        let render = StreamRenderState::new();
        for (action, status, output, expected) in [
            (
                "recall",
                "failed",
                r#"{"error":{"code":"memory_service_failure","message":"private"}}"#,
                "Memory service unavailable",
            ),
            (
                "recall",
                "failed",
                r#"{"error":{"code":"memory_consent_denied"}}"#,
                "Memory access denied",
            ),
            (
                "recall",
                "completed",
                r#"{"items":[]}"#,
                "No matching memories",
            ),
            (
                "remember",
                "completed",
                r#"{"status":"completed","memory_id":"p1"}"#,
                "Saved memory · /memory",
            ),
            (
                "update",
                "completed",
                r#"{"status":"completed","memory_id":"p2"}"#,
                "Updated memory · /memory",
            ),
            (
                "remember",
                "completed",
                r#"{"status":"queued","memory_id":"p1"}"#,
                "Memory change pending · /memory",
            ),
            (
                "remember",
                "completed",
                r#"{"status":"completed"}"#,
                "Memory change unconfirmed · /memory",
            ),
            (
                "forget",
                "completed",
                r#"{"status":"partial","purged":1}"#,
                "Some memories remain · /memory",
            ),
            (
                "recall",
                "completed",
                r#"{"items":[{"memory_id":"p1","content":"private"}]}"#,
                "Found 1 memory",
            ),
            (
                "recall",
                "completed",
                r#"{"items":[{"memory_id":"p1","content":"private"}],"astra_memory_reconciliation":{"omitted_ids":[],"more_working_memories_may_exist":false}}"#,
                "Found 1 memory",
            ),
            (
                "recall",
                "completed",
                r#"{"items":[],"astra_memory_reconciliation":{"message":"private"}}"#,
                "Memory search incomplete",
            ),
            (
                "update",
                "failed",
                r#"{"status":"completed","memory_id":"p1"}"#,
                "Memory",
            ),
        ] {
            let args = serde_json::json!({"action":action,"content":"private"});
            assert_eq!(
                render.format_tool_description_with_output("memory", &args, Some((status, output))),
                expected
            );
            assert!(
                render
                    .format_output_summary("memory", output, status)
                    .is_none()
            );
        }
    }

    #[test]
    fn format_tool_description_skill_and_mcp() {
        let r = StreamRenderState::new();
        // skill
        assert_eq!(
            r.format_tool_description("skill", &serde_json::json!({"skill_name": "code-review"})),
            "Running skill: code-review"
        );
        // mcp with server_and_tool
        assert_eq!(
            r.format_tool_description("mcp_github_search_repos", &serde_json::json!({})),
            "MCP github search_repos"
        );
        // mcp without underscore
        assert_eq!(
            r.format_tool_description("mcp_mytool", &serde_json::json!({})),
            "MCP mytool"
        );
    }

    #[test]
    fn format_utility_and_meta_previews() {
        // utility
        assert_eq!(
            format_tool_display_from_preview("ask_user", Some("Continue with the refactor?")),
            "Asking user: \"Continue with the refactor?\""
        );
        assert_eq!(
            format_tool_display_from_preview("sleep", Some("1500ms (waiting for CI)")),
            "Sleeping: 1500ms (waiting for CI)"
        );
        assert_eq!(
            format_tool_display_from_preview("tool_search", Some("\"select:git\"")),
            "Activating tools: \"select:git\""
        );
        // meta / agent
        assert_eq!(
            format_tool_display_from_preview(
                "agent",
                Some("Spawn agent: reviewer-A (code-review)")
            ),
            "Spawn agent: reviewer-A (code-review)"
        );
        assert_eq!(
            format_tool_display_from_preview("agent", Some("Get agent result: reviewer@abc12345")),
            "Get agent result: reviewer@abc12345"
        );
        assert_eq!(
            format_tool_display_from_preview("agent", Some("Send message: agent-2: Need review")),
            "Send message: agent-2: Need review"
        );
        assert_eq!(
            format_tool_display_from_preview("send_message", Some("agent-2: Need review")),
            "Send message: agent-2: Need review"
        );
        assert_eq!(
            format_tool_display_from_preview("env", Some("get PATH")),
            "Env: get PATH"
        );
        // memory
        assert_eq!(
            format_tool_display_from_preview("memory", Some("action=purge topic=...")),
            "Memory: action=purge topic=..."
        );
        assert_eq!(format_tool_display_from_preview("memory", None), "Memory");
        // web search
        let r = StreamRenderState::new();
        assert_eq!(
            r.format_tool_description(
                "web_search",
                &serde_json::json!({"query": "matrixone latest"})
            ),
            "Searching web: \"matrixone latest\""
        );
        assert_eq!(
            format_tool_display_from_preview("web_search", Some("matrixone latest")),
            "Searching web: \"matrixone latest\""
        );
        // analysis
        assert_eq!(
            format_tool_display_from_preview("get_agent_info", Some("budget")),
            "Getting agent info: budget"
        );
        assert_eq!(
            format_tool_display_from_preview("reflect", Some("why did the tool fail?")),
            "Reflecting: \"why did the tool fail?\""
        );
        assert_eq!(
            format_tool_display_from_preview("run_chain", Some("search-and-read")),
            "Running chain: search-and-read"
        );
    }

    #[test]
    fn format_session_and_rollback_previews() {
        // session state
        assert_eq!(
            format_tool_display_from_preview("powershell", Some("Get-ChildItem")),
            "PS> Get-ChildItem"
        );
        assert_eq!(
            format_tool_display_from_preview("adjust_config", Some("display.max_output_lines")),
            "Adjust config: display.max_output_lines"
        );
        assert_eq!(
            format_tool_display_from_preview("rollback_session_state", Some("turn 5")),
            "Rollback session state: turn 5"
        );
        // rollback tools
        assert_eq!(
            format_tool_display_from_preview("rollback_file_edits", Some("src/main.rs")),
            "Revert file edits: src/main.rs"
        );
        assert_eq!(
            format_tool_display_from_preview("rollback_database_snapshots", Some("snap_123")),
            "Revert DB snapshots: snap_123"
        );
    }

    #[test]
    fn format_code_tool_previews() {
        // mo
        assert_eq!(
            format_tool_display_from_preview("mo_query", Some("select * from users")),
            "MatrixOne query: \"select * from users\""
        );
        // code navigation
        assert_eq!(
            format_tool_display_from_preview("hover_info", Some("src/lib.rs:42:3")),
            "Hover info at src/lib.rs:42:3"
        );
        assert_eq!(
            format_tool_display_from_preview(
                "type_hierarchy",
                Some("SessionStore (implementations)")
            ),
            "Type hierarchy for SessionStore (implementations)"
        );
        assert_eq!(
            format_tool_display_from_preview("symbol_search", Some("SessionFacts")),
            "Search symbol SessionFacts"
        );
        assert_eq!(
            format_tool_display_from_preview("lsp", Some("hover src/lib.rs:42:3")),
            "LSP: hover src/lib.rs:42:3"
        );
        // remaining
        assert_eq!(
            format_tool_display_from_preview("rename_symbol", Some("SessionStore -> StoreSession")),
            "Rename symbol SessionStore -> StoreSession"
        );
        assert_eq!(
            format_tool_display_from_preview("dead_code", Some("src/ (function)")),
            "Find dead code: src/ (function)"
        );
        assert_eq!(
            format_tool_display_from_preview("extract_members", Some("src/lib.rs:88")),
            "Extract members: src/lib.rs:88"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn catch_tool_execution_panic_reports_error_output() {
        let (outcome, duration_ms) = catch_tool_execution_panic(async {
            std::thread::sleep(std::time::Duration::from_millis(10));
            panic!("boom");
        })
        .await;
        assert!(duration_ms >= 10);
        assert!(outcome.output.contains("Tool execution panicked: boom"));
        assert!(outcome.tool_result_fields.is_none());
    }

    #[test]
    fn edge_tool_rejection_uses_consistent_non_execution_facts() {
        use super::edge_tool_result_status;
        use serde_json::Map;
        let mut fields = Map::new();
        astra_tools::execution_outcome::insert_not_executed_fact(&mut fields);
        fields.insert("side_effects_maybe".into(), Value::Bool(false));
        assert_eq!(edge_tool_result_status(true, Some(&fields)), "rejected");
        assert_eq!(edge_tool_result_status(false, Some(&fields)), "completed");
        for (key, value) in [
            ("execution_started", Value::Bool(true)),
            ("execution_fact", Value::String("unknown".into())),
            ("side_effects_maybe", Value::Bool(true)),
            ("disposition", Value::String("executed".into())),
        ] {
            let mut contradictory = fields.clone();
            contradictory.insert(key.into(), value);
            assert_eq!(
                edge_tool_result_status(true, Some(&contradictory)),
                "failed"
            );
        }
        fields.insert("status".into(), Value::String("cancelled".into()));
        fields.insert("error_kind".into(), Value::String("cancelled".into()));
        assert_eq!(edge_tool_result_status(true, Some(&fields)), "cancelled");
    }

    #[test]
    fn edge_tool_outcome_status_prefers_structured_error_flag() {
        let outcome = crate::edge_tools::ToolExecutionOutcome {
            sandbox_approval_scope: None,
            output: "plain body from failing transport".to_string(),
            tool_result_fields: None,
            is_error: true,
        };
        assert_eq!(edge_tool_outcome_status(&outcome), "failed");
    }

    #[test]
    fn edge_tool_outcome_status_uses_only_typed_executor_cancellation() {
        for started in [false, true] {
            let result = astra_tools::cancelled_tool_result("bash", started);
            let mut outcome = crate::edge_tools::ToolExecutionOutcome {
                sandbox_approval_scope: None,
                output: result.output,
                tool_result_fields: result.metadata,
                is_error: result.is_error,
            };
            assert_eq!(edge_tool_outcome_status(&outcome), "cancelled");
            outcome.is_error = false;
            assert_eq!(edge_tool_outcome_status(&outcome), "completed");
            outcome.is_error = true;
            outcome
                .tool_result_fields
                .as_mut()
                .unwrap()
                .remove("error_kind");
            assert_eq!(
                edge_tool_outcome_status(&outcome),
                if started { "failed" } else { "rejected" }
            );
        }
    }

    #[test]
    fn edge_tool_outcome_status_keeps_agent_interrupted_as_completed_tool_call() {
        let outcome = crate::edge_tools::ToolExecutionOutcome {
            sandbox_approval_scope: None,
            output: serde_json::json!({
                "status": "interrupted",
                "finish_reason": "budget_exhausted",
                "result": "partial review"
            })
            .to_string(),
            tool_result_fields: None,
            is_error: false,
        };

        assert_eq!(edge_tool_outcome_status(&outcome), "completed");
    }

    #[test]
    fn successful_outcome_body_cannot_create_a_failed_terminal_status() {
        let outcome = crate::edge_tools::ToolExecutionOutcome {
            sandbox_approval_scope: None,
            output: "Error: a successful file read returned this first line".to_string(),
            tool_result_fields: None,
            is_error: false,
        };
        assert_eq!(edge_tool_outcome_status(&outcome), "completed");
    }

    // ── Skill/MCP output summary tests ──

    #[test]
    fn terminal_edit_diff_owns_its_row_geometry_without_generic_preview_indent() {
        let summary = ToolOutputSummary {
            kind: ToolOutputSummaryKind::Diff,
            text: "@@ -1 +1 @@\n-old\n+new".into(),
        };

        let rendered = format_terminal_tool_summary("str_replace", &summary, false);
        let plain = crate::cli::terminal_region::strip_ansi_codes(&rendered);
        let rows = plain.lines().collect::<Vec<_>>();

        assert_eq!(rows[1].trim(), "1 - old");
        assert_eq!(rows[2].trim(), "1 + new");
        assert!(
            rendered
                .lines()
                .nth(1)
                .unwrap_or_default()
                .contains("\x1b[K"),
            "edit diff rows must erase through the physical terminal edge: {rendered:?}"
        );
        assert!(
            !rows[1].starts_with("       1 -"),
            "edit rows must not receive the generic four-column preview indent: {:?}",
            rows[1]
        );
    }

    #[test]
    fn output_summary_basics() {
        let r = StreamRenderState::new();
        // skill: collapses preview lines
        let s = r
            .format_output_summary(
                "skill",
                "Result line 1\nResult line 2\nResult line 3\nLine 4\nLine 5",
                "completed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Preview);
        assert_eq!(s.text, "5 output lines captured");
        // skill empty
        assert!(r.format_output_summary("skill", "", "completed").is_none());
        assert!(
            r.format_output_summary("skill", "   \n  \n", "completed")
                .is_none()
        );

        // mcp: collapses + json arrays + empty
        let s = r
            .format_output_summary(
                "mcp_github_search",
                "Found 3 repos\nrepo1\nrepo2\nrepo3",
                "completed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Preview);
        assert_eq!(s.text, "4 output lines captured");
        let s = r
            .format_output_summary(
                "mcp_github_search",
                r#"[{"name":"repo1","stars":10},{"name":"repo2","stars":5}]"#,
                "completed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "json array · 2 items · keys: name, stars");
        assert!(
            r.format_output_summary("mcp_github_search", "", "completed")
                .is_none()
        );

        // bash
        let s = r
            .format_output_summary("bash", "line 1\nline 2\nline 3\nline 4", "completed")
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Preview);
        assert_eq!(s.text, "4 lines captured");
        // failure
        let s = r
            .format_output_summary("bash", "", "failed")
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Error);
        assert_eq!(s.text, "bash ended without a result payload");
        let s = r
            .format_output_summary(
                "str_replace",
                "STR_REPLACE FAILED — FILE NOT MODIFIED\n\nWHAT: old_str not found in file.\nWHY:  bytes differ\nNEXT: re-read",
                "failed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Error);
        assert_eq!(s.text, "old_str not found in file.");

        // grep: match counts + no matches
        let s = r
            .format_output_summary(
                "grep",
                "src/a.rs:10:foo\nsrc/a.rs:11:foo\nsrc/b.rs:8:foo",
                "completed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Preview);
        assert_eq!(s.text, "3 matches in 2 file(s)");
        let s = r
            .format_output_summary("grep", "No matches found", "completed")
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "no matches");

        // glob
        let s = r
            .format_output_summary("glob", "No files found", "completed")
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "no matches");

        // str_replace
        let s = r.format_output_summary("str_replace", "<<<ASTRA_UNIFIED_DIFF>>>\n--- a/src/hello.py\n+++ b/src/hello.py\n@@ -1,2 +1,3 @@\n-print(\"old\")\n+print(\"new\")\n+print(\"more\")\n<<<END_ASTRA_UNIFIED_DIFF>>>", "completed").expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Diff);
        assert!(s.text.contains("--- a/src/hello.py"));
        assert!(s.text.contains("+++ b/src/hello.py"));
        assert!(s.text.contains("@@ -1,2 +1,3 @@"));
        assert!(s.text.contains("+print(\"new\")"));
        assert!(!s.text.contains('\x1b'));

        // generic json
        let s = r
            .format_output_summary(
                "custom_tool",
                r#"{"status":"completed","count":2,"items":["a","b"]}"#,
                "completed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "json object · keys: count, items, status");
    }

    #[test]
    fn web_fetch_output_summary() {
        let r = StreamRenderState::new();
        // markdown heading
        let s = r
            .format_output_summary(
                "web_fetch",
                "# MatrixOne Docs\n\nWelcome to the docs.\nMore details.",
                "completed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "MatrixOne Docs · 3 lines");
        // html title
        let s = r.format_output_summary("web_fetch", "<html><head><title>Release Notes</title></head><body><p>Shipped.</p></body></html>", "completed").expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "Release Notes · 1 line");
        // structured json title
        let s = r.format_output_summary("web_fetch", &serde_json::json!({"metadata": {"title": "Structured Docs"}, "content": "# Ignored Heading\n\nBody"}).to_string(), "completed").expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "Structured Docs · 2 lines");
    }

    #[test]
    fn mo_query_output_summary() {
        let r = StreamRenderState::new();
        // row and column counts
        let s = r.format_output_summary("mo_query", "+----+-------+\n| id | name  |\n+----+-------+\n| 1  | alice |\n| 2  | bob   |\n+----+-------+\n", "completed").expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "2 rows · cols: id, name");
        // query ok messages
        let s = r
            .format_output_summary(
                "mo_query",
                "Query OK, 1 row affected (0.02 sec)",
                "completed",
            )
            .expect("summary");
        assert_eq!(s.kind, ToolOutputSummaryKind::Structural);
        assert_eq!(s.text, "Query OK, 1 row affected (0.02 sec)");
    }

    #[test]
    fn text_xml_cleanup_and_deferred_render() {
        // xml tags stripped at finalization
        let mut buf = "intro\n<think>internal reasoning</think>\nconclusion".to_string();
        streaming_md::strip_xml_tags_inplace(&mut buf);
        assert_eq!(buf, "intro\nconclusion");

        // deferred rendering: text returned via result.full_text, not stdout
        let mut result = TurnResult::new();
        result.core.full_text = "The answer is 42.".to_string();
        assert!(!result.core.has_tool_calls);
        assert!(result.edge_tool_round.is_empty());
        assert_eq!(result.core.full_text, "The answer is 42.");
    }

    #[test]
    fn final_stream_text_cleanup_removes_unclosed_thinking_without_tool_work() {
        let mut result = TurnResult::new();
        result.core.full_text = "Final answer\n<think>hidden partial".to_string();

        sanitize_final_stream_text(&mut result, false);

        assert!(!turn_has_tool_work(&result));
        assert_eq!(result.core.full_text.trim(), "Final answer");
        assert!(!result.core.full_text.contains("hidden partial"));
    }

    #[test]
    fn final_stream_text_cleanup_strips_degraded_tool_xml_only_for_tool_turns() {
        let mut explanation = TurnResult::new();
        explanation.core.full_text =
            "The literal <invoke name=\"bash\"> tag appears in this review.".to_string();
        sanitize_final_stream_text(&mut explanation, false);
        assert!(
            explanation
                .core
                .full_text
                .contains("<invoke name=\"bash\">"),
            "non-tool answers may legitimately discuss XML-like tool tags"
        );

        let mut tool_turn = TurnResult::new();
        tool_turn.core.has_tool_calls = true;
        let recorded_text = "I will call a tool.\n<invoke name=\"bash\">\n<parameter name=\"command\">pwd</parameter>";
        tool_turn.core.full_text = recorded_text.to_owned();
        tool_turn.core.recorded_run_output.text = Some(recorded_text.to_owned());
        sanitize_final_stream_text(&mut tool_turn, false);
        assert!(turn_has_tool_work(&tool_turn));
        assert!(!tool_turn.core.full_text.contains("<invoke"));
        assert!(!tool_turn.core.full_text.contains("<parameter"));
        assert!(!tool_turn.core.full_text.contains("pwd</parameter>"));
        assert_eq!(
            tool_turn.core.recorded_run_output.text.as_deref(),
            Some(recorded_text)
        );

        let mut explanation_after_tool = TurnResult::new();
        explanation_after_tool.core.has_tool_calls = true;
        explanation_after_tool.core.full_text =
            "A literal <invoke name=\"bash\"> appears in this review.".to_string();
        sanitize_final_stream_text(&mut explanation_after_tool, false);
        assert_eq!(
            explanation_after_tool.core.full_text,
            "A literal <invoke name=\"bash\"> appears in this review."
        );
    }

    #[test]
    fn root_answer_remains_raw_only_for_an_admitted_action() {
        use astra_turn_types::tool_ledger_receipt::{
            ToolLedgerReceipt, ToolLedgerResultClassCounts,
        };
        use serde_json::json;

        let raw = "Based on the supplied query, here is the context.\n\n## Answer\ncanonical answer<think>private reasoning</think>\n<invoke name=\"bash\">\n<parameter name=\"command\">pwd</parameter>";
        let receipt = ToolLedgerReceipt::new(
            "root",
            1,
            1,
            1,
            0,
            ToolLedgerResultClassCounts {
                succeeded: 1,
                ..Default::default()
            },
            1,
            "a".repeat(64),
            true,
        );
        for status in ["completed", "failed"] {
            let mut ordinary = TurnResult::new();
            let mut pending = Vec::new();
            let mut events = vec![
                json!({"type":"session_info", "session_id":"session", "run_id":"root"}),
                json!({"type":"text_done", "run_id":"root", "full_text":raw}),
                json!({"type":"usage", "usage_scope":"run_total", "run_id":"root",
                    "input_tokens":23, "output_tokens":7, "tool_call_count":1}),
            ];
            let mut terminal = json!({"type":"run_finished", "run_id":"root",
                "owner_generation":1, "status":status, "tool_ledger_receipt":receipt});
            if status == "failed" {
                terminal["error_kind"] = json!("server_error");
                terminal["error"] = json!("provider fixture declined");
            }
            events.push(terminal);
            if status == "completed" {
                events.push(json!({"type":"turn_complete", "run_id":"root",
                    "continuation_owner":"server", "tool_calls_count":1,
                    "observation_tool_calls_count":0, "tools_used":["read_file"],
                    "llm_rounds":2, "tool_ledger_receipt":receipt}));
            }
            for event in events {
                super::dispatch_chat_turn_sse_event_block(
                    &format!("data: {event}\n\n"),
                    &mut ordinary.core,
                    &mut pending,
                );
            }
            assert_eq!(
                ordinary
                    .core
                    .observed_root_terminal()
                    .unwrap()
                    .status
                    .as_str(),
                status
            );
            let mut scoped = TurnResult::new();
            scoped.core = ordinary.core.clone();
            super::sanitize_final_stream_text(&mut ordinary, false);
            super::sanitize_final_stream_text(&mut scoped, true);
            assert_eq!(
                ordinary.full_text,
                "Based on the supplied query, here is the context.\n\n## Answer\ncanonical answer"
            );
            assert_eq!(ordinary.core.recorded_run_output.text.as_deref(), Some(raw));
            assert_eq!(scoped.full_text, raw);
            assert_eq!(scoped.core.recorded_run_output.text.as_deref(), Some(raw));
        }
    }

    // ── Edge-path skill execution tests ─────────────────────────────────────

    #[serial_test::serial]
    #[tokio::test]
    async fn skill_callbacks_execute_each_request_with_its_admitted_scope() {
        use crate::cli::permission_manager::PermissionManager;

        // Use repository-local directories, outside the default temp allowlist.
        let base = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let workspace = base.path().join("workspace");
        let directory = base.path().join("skill-source").join("skills");
        std::fs::create_dir_all(&workspace).unwrap();
        for name in ["code-review", "test-writer"] {
            let path = directory.join(name);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(
                path.join("SKILL.md"),
                format!(
                    "---\nname: {name}\ndescription: Review workflow\n---\n{name} instructions."
                ),
            )
            .unwrap();
        }
        let reference_dir = directory.join("code-review").join("references");
        std::fs::create_dir_all(&reference_dir).unwrap();
        let reference = reference_dir.join("probe.md");
        std::fs::write(&reference, "reference from selected skill root").unwrap();
        let mut registry = astra_runtime::skills::registry::UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(
            astra_skills::providers::LocalSkillProvider::with_paths(vec![directory.clone()]),
        ));
        registry.discover_all().await.unwrap();
        let (fixture, _) = ParallelBatchFixture::new().await;
        let mut permissions = PermissionManager::with_project(false, &workspace);
        let (approval_tx, mut approval_rx) = tokio::sync::mpsc::channel(1);
        let mut host = fixture.host(&workspace, None);
        host.perm_manager = Some(&mut permissions);
        host.approval_request_tx = Some(approval_tx);
        host.skill_resolver = Some(std::sync::Arc::new(
            astra_runtime::skills::registry::UnifiedSkillResolver::new(std::sync::Arc::new(
                registry,
            )),
        ));
        let mut requests = Vec::new();
        let mut results = Vec::new();
        for (id, tool, args, scope, succeeds) in [
            (
                "search",
                "discover_skills",
                serde_json::json!({"query":"review"}),
                Some(vec!["code-review".to_string()]),
                true,
            ),
            (
                "resource-before-load",
                "skill",
                serde_json::json!({"skill_name":"code-review","resource_path":"references/probe.md"}),
                Some(vec!["code-review".to_string()]),
                false,
            ),
            (
                "load",
                "skill",
                serde_json::json!({"skill_name":"code-review"}),
                Some(vec!["code-review".to_string()]),
                true,
            ),
            (
                "child-load",
                "skill",
                serde_json::json!({"skill_name":"code-review"}),
                Some(vec!["code-review".to_string()]),
                true,
            ),
            (
                "resource-after-load",
                "skill",
                serde_json::json!({"skill_name":"code-review","resource_path":"references/probe.md"}),
                Some(vec!["code-review".to_string()]),
                false,
            ),
            (
                "invalid-resource-after-load",
                "skill",
                serde_json::json!({"skill_name":"code-review","resource_path":null}),
                Some(vec!["code-review".to_string()]),
                false,
            ),
            (
                "repeat",
                "skill",
                serde_json::json!({"skill_name":"code-review", "task":"a different review"}),
                Some(vec!["code-review".to_string()]),
                true,
            ),
            (
                "revoked",
                "skill",
                serde_json::json!({"skill_name":"code-review"}),
                Some(vec![]),
                false,
            ),
            (
                "excluded",
                "skill",
                serde_json::json!({"skill_name":"test-writer"}),
                Some(vec!["code-review".to_string()]),
                false,
            ),
            (
                "missing",
                "skill",
                serde_json::json!({"skill_name":"code-review"}),
                None,
                false,
            ),
        ] {
            let mut request = parallel_batch_request("skills", id, tool, args);
            (request.run_id, request.turn_chain_id) = if id == "child-load" {
                ("skill-child-run".into(), "skill-child-chain".into())
            } else {
                ("skill-scope-run".into(), "skill-scope-chain".into())
            };
            request.admitted_skill_names = scope;
            host.on_server_tool_surface_admission(&request).unwrap();
            let mut settled = host.execute_tools_batch(vec![request.clone()]).await;
            let result = settled.pop().unwrap();
            assert_eq!(
                result.status == "completed",
                succeeds,
                "{id}: {}",
                result.output
            );
            if id == "search" {
                assert!(result.output.contains("code-review"));
                assert!(!result.output.contains("test-writer"));
            }
            if id == "load" || id == "child-load" {
                let expected = directory.join("code-review");
                assert!(result.output.contains(expected.to_str().unwrap()));
                assert!(!result.output.contains(workspace.to_str().unwrap()));
            }
            let record =
                astra_turn_core::headless::journal::journal_record_edge_tool_result(&result);
            if id.starts_with("resource-") {
                assert!(result.output.starts_with("Failed to read skill resource:"));
            }
            if id == "invalid-resource-after-load" {
                assert_eq!(result.output, "skill_resource_path_invalid");
            }
            if succeeds {
                assert_eq!(
                    record.disposition,
                    Some(astra_services::session_journal::ToolCallDisposition::Executed),
                );
            }
            if id == "repeat" {
                assert!(result.output.contains("a different review"));
            }
            if !succeeds {
                assert!(!result.output.contains("<skill-loaded"));
                if id == "revoked" || id == "missing" || id == "invalid-resource-after-load" {
                    assert_eq!(
                        record.disposition,
                        Some(astra_services::session_journal::ToolCallDisposition::Rejected),
                    );
                }
            }
            requests.push(request);
            results.push(result);
        }
        for (id, path, exists) in [
            ("read-reference", reference, true),
            ("missing-reference", reference_dir.join("missing.md"), false),
        ] {
            let mut request = parallel_batch_request(
                "skills",
                id,
                "read_file",
                serde_json::json!({"path": path}),
            );
            request.run_id = "skill-scope-run".to_string();
            request.turn_chain_id = "skill-scope-chain".to_string();
            host.on_server_tool_surface_admission(&request).unwrap();
            let mut execution = Box::pin(host.execute_tools_batch(vec![request.clone()]));
            let read_results = if exists {
                let approval = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! {
                        _ = &mut execution => panic!("outside workspace must await approval"),
                        approval = approval_rx.recv() => approval.expect("approval request"),
                    }
                })
                .await
                .expect("approval is requested promptly");
                assert_eq!(approval.tool, "sandbox_expand:read_file");
                approval
                    .response_tx
                    .send(chat_stream::ApprovalResponse::AllowOnce)
                    .unwrap();
                execution.await
            } else {
                tokio::select! {
                    result = &mut execution => result,
                    approval = approval_rx.recv() => {
                        approval.expect("approval request").response_tx
                            .send(chat_stream::ApprovalResponse::AllowOnce).unwrap();
                        execution.await
                    }
                }
            };
            let result = read_results.into_iter().next().unwrap();
            if exists {
                assert_eq!(result.status, "completed", "{}", result.output);
                assert!(result.output.contains("reference from selected skill root"));
            } else {
                assert_ne!(
                    result.status, "completed",
                    "missing file must not read successfully"
                );
            }
            requests.push(request);
            results.push(result);
        }
        fixture.assert_settlements(&requests, &results).await;
    }

    // ── CLI skill-loaded marker tests ──────────────────────────────────

    #[test]
    fn skill_loaded_marker() {
        // appended to successful result
        let raw = "# Skill: review-changes\n\nYou are now executing...";
        let result = append_skill_loaded_marker(raw, "review-changes");
        assert!(
            result.contains("<skill-loaded name=\"review-changes\"/>"),
            "successful skill result must carry the marker: {result}"
        );
        assert!(
            result.ends_with("<skill-loaded name=\"review-changes\"/>"),
            "marker must be at the very end so LLM sees it last: {result}"
        );

        // The caller uses typed execution status, not the output text.
        let result = append_skill_loaded_marker("Error: example data", "review-changes");
        assert!(result.contains("<skill-loaded"));

        // sanitizes XML special chars
        let result = append_skill_loaded_marker("ok", "a<b>&c\"d");
        assert!(
            result.contains("a_b__c_d"),
            "XML special chars must be replaced with `_`: {result}"
        );
        assert!(
            !result.contains('<') || result.matches('<').count() == 1,
            "only the opening `<skill-loaded` angle bracket may remain: {result}"
        );
    }

    #[test]
    fn failed_cli_skill_grants_neither_marker_nor_parallel_topology() {
        struct ParallelResolver;

        impl astra_skills::traits::SkillResolver for ParallelResolver {
            fn resolve(
                &self,
                name: &str,
            ) -> Result<astra_skills::traits::ResolvedSkill, astra_skills::SkillError> {
                Err(astra_skills::SkillError::NotFound(name.to_string()))
            }

            fn available_skills(&self) -> Vec<astra_skills::traits::SkillToolInfo> {
                Vec::new()
            }

            fn execution_topology(
                &self,
                _name: &str,
            ) -> Option<astra_skills::manifest::SkillExecutionTopology> {
                Some(astra_skills::manifest::SkillExecutionTopology::ParallelSubruns)
            }
        }

        let (output, topology, loaded) = finalize_cli_skill_execution(
            &ParallelResolver,
            "parallel-review",
            astra_runtime::turn::skill_tool::SkillCallResult {
                rejected_before_execution: false,
                output: "execution completed but verification failed".to_string(),
                success: true,
                activation: None,
                verification: Some(astra_runtime::turn::skill_tool::SkillVerificationOutcome {
                    all_required_passed: false,
                }),
            },
        );

        assert_eq!(output, "execution completed but verification failed");
        assert!(!loaded);
        assert_eq!(topology, None);
        assert!(!output.contains("<skill-loaded"));

        let (output, topology, loaded) = finalize_cli_skill_execution(
            &ParallelResolver,
            "parallel-review",
            astra_runtime::turn::skill_tool::SkillCallResult {
                rejected_before_execution: false,
                output: "input validation failed".to_string(),
                success: false,
                activation: None,
                verification: None,
            },
        );
        assert_eq!(output, "input validation failed");
        assert!(!loaded);
        assert_eq!(topology, None);
    }

    fn provider_round_feedback_event(
        session_id: &str,
        run_id: &str,
        completed: u32,
        request_id: Option<&str>,
    ) -> Value {
        let agentic_round_index = completed.saturating_sub(1);
        serde_json::json!({
            "type": "runtime_feedback",
            "runtime_feedback": {
                "schema_version": 4,
                "identity": {
                    "session_id": session_id,
                    "run_id": run_id,
                    "agent_id": "orchestrator",
                    "model_id": "test-model",
                    "topology": "cli_server",
                    "request": request_id.map(|request_id| serde_json::json!({
                        "request_id": request_id,
                        "request_hash": format!("hash-{request_id}"),
                        "round": agentic_round_index,
                        "attempt": 0
                    }))
                },
                "progress": {
                    "session_turn": 1,
                    "agentic_round_index": agentic_round_index,
                    "llm_rounds_completed": completed,
                    "slice_round_limit": 8,
                    "slice_rounds_remaining": 8_u32.saturating_sub(completed),
                    "absolute_round_ceiling": 16
                },
                "context": {
                    "compaction_tier": "normal"
                },
                "was_truncated": false,
                "policy_feedback": {"state": "not_evaluated"}
            }
        })
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn accepted_permission_survives_root_failure_during_held_callback() {
        let server = MockServer::start().await;
        let callback_started = std::sync::Arc::new(tokio::sync::Notify::new());
        let started = callback_started.clone();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |_: &wiremock::Request| {
                started.notify_one();
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"ok": true}))
                    .set_delay(std::time::Duration::from_millis(800))
            })
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let root = tempdir().unwrap();
        std::fs::write(root.path().join("data.txt"), "actual result").unwrap();
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(root.path()).with_active_session_id("session"),
        );
        let mut manager =
            crate::cli::permission_manager::PermissionManager::with_project(false, root.path());
        manager.set_mode(crate::cli::permission_manager::PermissionMode::Auto);
        let signal = manager.permission_control_signal();
        let mirror = manager.mode_mirror_handle();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut manager),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut stream = Box::pin(futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv()
                .await
                .map(|bytes| (Ok::<Vec<u8>, String>(bytes), rx))
        }));
        let producer = tokio::spawn(async move {
            let initial = [
                serde_json::json!({"type":"session_info","session_id":"session","run_id":"run"}),
                serde_json::json!({
                    "type":"tool_request","session_id":"session","run_id":"run",
                    "turn_chain_id":"chain","request_id":"tool-1",
                    "schema_admitted_by_server":true,"execution_timeout_ms":30000,
                    "execution_deadline_unix_ms":4102444800000_u64,
                    "tool":"read_file","args":{"path":"data.txt"}
                }),
                serde_json::json!({"type":"text_delta","content":"working"}),
            ]
            .into_iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>();
            tx.send(initial.into_bytes()).await.unwrap();
            callback_started.notified().await;
            signal.accepted(
                "run",
                &astra_turn_types::RunPermissionModeSelection {
                    request_id: "mode-2".into(),
                    mode: crate::cli::permission_manager::PermissionMode::Bypass,
                    revision: 2,
                },
            );
            let terminal = [
                    serde_json::json!({
                        "type":"permission_mode_applied","session_id":"session","run_id":"run",
                        "request_id":"mode-2","mode":"bypass","revision":2,
                        "round_index":2,"owner_generation":1
                    }),
                    serde_json::json!({"type":"run_error","run_id":"run","error":"failed","error_kind":"budget_exhausted"}),
                    serde_json::json!({"type":"run_finished","run_id":"run","status":"failed",
                    "owner_generation":1,"error":"failed","error_kind":"budget_exhausted"}),
                ]
                .into_iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect::<String>();
            tx.send(terminal.into_bytes()).await.unwrap();
        });
        let (result, abort) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::consume_sse_stream_cancellable(
                &mut stream,
                &mut host,
                std::time::Duration::from_secs(2),
                None,
                None,
            ),
        )
        .await
        .expect("callback and failure must settle");
        producer.await.unwrap();
        assert_eq!(abort, Some(astra_core::ErrorKind::BudgetExhausted));
        assert_eq!(result.tool_results.len(), 1);
        assert_eq!(
            mirror.current(),
            crate::cli::permission_manager::PermissionMode::Bypass
        );
        assert_eq!(mirror.applied_request_id().as_deref(), Some("mode-2"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn root_terminal_interrupts_cloud_approval_without_posting_denial() {
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let root = tempdir().unwrap();
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(root.path()));
        let mut manager =
            crate::cli::permission_manager::PermissionManager::with_project(false, root.path());
        let (approval_tx, mut approval_rx) = tokio::sync::mpsc::channel(4);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut manager),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: Some(approval_tx),
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let (observer, edge) = host.split();
        let approval = edge.resolve_approval(
            "approval-1",
            "write_file",
            astra_thin_client::ApprovalKind::Standard,
            Some("session"),
            Some("run"),
            Some("data.txt"),
            None,
        );
        tokio::pin!(approval);
        let request = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::select! {
                request = approval_rx.recv() => request.unwrap(),
                _ = &mut approval => panic!("approval must first be presented"),
            }
        })
        .await
        .unwrap();
        observer.on_edge_admission_closed();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), &mut approval)
            .await
            .expect("terminal must interrupt approval");
        assert_eq!(result.decision, "deny");
        assert!(result.reason.unwrap().contains("interrupted"));
        assert!(request.response_tx.is_closed());
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn sampled_live_event_reports_gap_to_the_backpressured_consumer() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let root = tempdir().unwrap();
        let mut host = fixture.host(root.path(), None);
        let (tx, mut rx) = tokio::sync::mpsc::channel(3);
        tx.try_send(chat_stream::StreamEvent::StatusLine("occupied".into()))
            .unwrap();
        host.observer.shared.stream_event_tx = Some(tx);
        host.observer
            .on_agent_live_event(astra_turn_core::agent_live_event::AgentLiveEvent {
                run_id: "child-run".into(),
                agent_id: "child-agent".into(),
                kind: astra_turn_core::agent_live_event::AgentLiveEventKind::OutputDelta {
                    model_item_id: None,
                    text: "missed".into(),
                },
            })
            .await;
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::StatusLine(_))
        ));
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::AgentLiveGap(gap))
                if gap.run_id == "child-run" && gap.agent_id == "child-agent"
                    && gap.dropped_event_count == 1
        ));
    }

    #[tokio::test]
    async fn callback_warning_uses_reserved_channel_capacity() {
        let (fixture, _) = ParallelBatchFixture::new().await;
        let root = tempdir().unwrap();
        let mut host = fixture.host(root.path(), None);
        let (tx, mut rx) = tokio::sync::mpsc::channel(3);
        tx.try_send(chat_stream::StreamEvent::StatusLine("occupied".into()))
            .unwrap();
        host.edge.shared.stream_event_tx = Some(tx);
        let mut failures = Vec::new();
        host.edge.observe_parallel_callback(
            Ok((
                "run".into(),
                (
                    Err(astra_thin_client::ThinClientError::Api {
                        status: reqwest::StatusCode::FORBIDDEN,
                        body: "denied".into(),
                    }),
                    None,
                ),
                "request".into(),
            )),
            "tok",
            &mut failures,
        );
        assert!(host.edge.edge_stop.admission.is_cancelled());
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::StatusLine(_))
        ));
        assert!(matches!(
            rx.recv().await,
            Some(chat_stream::StreamEvent::SystemWarning(message))
                if message.contains("Finishing work") && !message.contains("403")
        ));
    }

    #[tokio::test]
    async fn permission_application_event_updates_policy_and_rejects_stale_identity() {
        let temp = tempfile::tempdir().unwrap();
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(temp.path())
                .with_active_session_id("permission-session"),
        );
        let mut manager = crate::cli::permission_manager::PermissionManager::new(false);
        let mirror = manager.mode_mirror_handle();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: Some(&mut manager),
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        host.last_bound_run_id = Some("permission-run".into());
        let event = serde_json::json!({"type":"permission_mode_applied",
            "session_id":"permission-session", "run_id":"permission-run",
            "request_id":"mode-2", "mode":"bypass", "revision":2,
            "round_index":2, "owner_generation":1});
        host.on_accepted_sse_event(&event).await.unwrap();
        assert_eq!(
            mirror.current(),
            crate::cli::permission_manager::PermissionMode::Bypass
        );
        assert_eq!(mirror.applied_request_id().as_deref(), Some("mode-2"));
        let mut older = event.clone();
        older["revision"] = serde_json::json!(1);
        older["mode"] = serde_json::json!("prompt");
        older["request_id"] = serde_json::json!("mode-1");
        host.on_accepted_sse_event(&older).await.unwrap();
        assert_eq!(
            mirror.current(),
            crate::cli::permission_manager::PermissionMode::Bypass
        );
        let mut conflicting = event.clone();
        conflicting["mode"] = serde_json::json!("prompt");
        assert!(host.on_accepted_sse_event(&conflicting).await.is_err());
        let mut wrong_session = event.clone();
        wrong_session["session_id"] = serde_json::json!("another-session");
        assert!(host.on_accepted_sse_event(&wrong_session).await.is_err());
        assert_eq!(mirror.applied_request_id().as_deref(), Some("mode-2"));
    }

    #[tokio::test]
    async fn model_outcome_reaches_the_current_run_only() {
        let temp = tempfile::tempdir().unwrap();
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(temp.path()).with_active_session_id("session"),
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor,
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: Some(tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,
                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        host.last_bound_run_id = Some("run".into());
        let event = serde_json::json!({"type":"run_model_outcome",
            "session_id":"session", "run_id":"run",
            "outcome": {"selection":{"request_id":"change", "revision":3,
                "model":{"offering_id":"model"}, "reasoning":{"mode":"model_default"}},
                "owner_generation":1, "round_index":2,
                "result":{"status":"applied", "model":{"offering_id":"model"},
                    "reasoning":{"mode":"model_default"}}}});
        let mut wrong = event.clone();
        wrong["run_id"] = serde_json::json!("other-run");
        host.on_accepted_sse_event(&wrong).await.unwrap();
        wrong = event.clone();
        wrong["session_id"] = serde_json::json!("other-session");
        host.on_accepted_sse_event(&wrong).await.unwrap();
        wrong = event.clone();
        wrong["outcome"]["selection"]["revision"] = serde_json::json!(-1);
        host.on_accepted_sse_event(&wrong).await.unwrap();
        assert!(rx.try_recv().is_err());

        host.on_accepted_sse_event(&event).await.unwrap();
        assert!(
            matches!(rx.try_recv(), Ok(chat_stream::StreamEvent::RunModelOutcome {
            run_id, session_id, outcome
        }) if run_id == "run" && session_id == "session"
            && outcome.selection.request_id == "change")
        );
    }

    #[tokio::test]
    async fn repeated_edge_requests_keep_their_own_execution_and_callback() {
        let workspace = tempdir().unwrap();
        let (fixture, _) = ParallelBatchFixture::new().await;
        let mut host = fixture.host(workspace.path(), None);
        host.observer.accepted_session_id = Some("session-1".into());
        host.last_bound_run_id = Some("run-1".into());
        let feedback = provider_round_feedback_event("session-1", "run-1", 1, Some("request-1"));
        host.on_accepted_sse_event(&feedback).await.unwrap();
        let args = serde_json::json!({"path": "output.txt"});
        for index in 0..6 {
            let current = format!("version-{index}");
            std::fs::write(workspace.path().join("output.txt"), &current).unwrap();
            let result = host
                .execute_tools_batch(vec![parallel_batch_request(
                    "direct",
                    &format!("read-{index}"),
                    "read_file",
                    args.clone(),
                )])
                .await
                .remove(0);
            assert_eq!(result.status, "completed", "{}", result.output);
            assert!(result.output.contains(&current), "{}", result.output);
        }
        let callbacks = fixture.callbacks.received_requests().await.unwrap();
        assert_eq!(
            callbacks.len(),
            6,
            "each fresh request receives its own callback"
        );
        for (index, request) in callbacks.iter().enumerate() {
            let result: astra_thin_client::ToolResultRequest =
                serde_json::from_slice(&request.body).unwrap();
            assert_eq!(result.request_id, format!("read-{index}"));
            assert_eq!(result.status, "completed");
        }
        let wrong = provider_round_feedback_event("other-session", "run-1", 2, Some("request-2"));
        assert!(
            host.on_accepted_sse_event(&wrong).await.is_err(),
            "feedback still validates stream identity"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn unsupported_transactional_batch_is_rejected_before_any_effect() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        executor
            .journal_turn_index
            .store(3, std::sync::atomic::Ordering::Relaxed);

        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let results = host
            .execute_tools_batch(vec![
                ToolBatchRequest {
                    work_attribution: None,
                    admitted_skill_names: None,
                    session_id: "test-session".to_string(),
                    run_id: "test-run".to_string(),
                    turn_chain_id: "test-chain".to_string(),
                    request_id: "tr-1".to_string(),
                    read_only_execution: false,
                    execution_timeout_ms: 300_000,
                    command_timeout_cap_ms: None,
                    execution_deadline_unix_ms: 4_102_444_800_000,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_millis(300_000),
                    tool: "write_file".to_string(),
                    args: serde_json::json!({
                        "path": "txn.txt",
                        "content": "hello\n",
                        "transaction_id": "tx-1",
                        "rollback_on_failure": true,
                    }),
                },
                ToolBatchRequest {
                    work_attribution: None,
                    admitted_skill_names: None,
                    session_id: "test-session".to_string(),
                    run_id: "test-run".to_string(),
                    turn_chain_id: "test-chain".to_string(),
                    request_id: "tr-2".to_string(),
                    read_only_execution: false,
                    execution_timeout_ms: 300_000,
                    command_timeout_cap_ms: None,
                    execution_deadline_unix_ms: 4_102_444_800_000,
                    execution_deadline_at: tokio::time::Instant::now()
                        + std::time::Duration::from_millis(300_000),
                    tool: "read_file".to_string(),
                    args: serde_json::json!({
                        "path": "missing.txt",
                        "transaction_id": "tx-1",
                        "rollback_on_failure": true,
                    }),
                },
            ])
            .await;

        assert_eq!(results.len(), 2);
        for result in &results {
            assert_eq!(result.status, "rejected");
            assert!(result.output.contains("automatic rollback is unsupported"));
            let fields = result.tool_result_fields.as_ref().unwrap();
            assert_eq!(fields.get("execution_started"), Some(&Value::Bool(false)));
        }
        assert!(!temp.path().join("txn.txt").exists());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn failed_edits_and_commands_preserve_prior_work() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let _journal_guard = JournalDirGuard::new(temp.path().join("sessions"));
        let session_id = "turn-rollback-str-replace-no-effect";
        std::fs::write(temp.path().join("first.txt"), "before\n").expect("seed first file");
        std::fs::write(temp.path().join("noop.txt"), "same\n").expect("seed no-op file");
        std::fs::write(temp.path().join("batch-noop.txt"), "same\n")
            .expect("seed batch no-op file");
        std::fs::write(temp.path().join("batch-missing.txt"), "current bytes\n")
            .expect("seed batch missing-anchor file");
        std::fs::write(
            temp.path().join("ambiguous.txt"),
            "repeat-anchor\nother\nrepeat-anchor\n",
        )
        .expect("seed ambiguous file");
        std::fs::write(
            temp.path().join("batch-ambiguous.txt"),
            "repeat\nother\nrepeat\n",
        )
        .expect("seed batch ambiguous file");
        for (path, contents) in [
            ("per-path-noop.txt", "same\n"),
            ("per-path-missing.txt", "current bytes\n"),
            ("per-path-ambiguous.txt", "repeat\nother\nrepeat\n"),
        ] {
            std::fs::write(temp.path().join(path), contents).expect("seed per-path batch file");
        }
        std::fs::write(temp.path().join("stale.txt"), "current bytes\n")
            .expect("seed stale-anchor file");
        let executor = std::sync::Arc::new(
            crate::edge_tools::ToolExecutor::new(temp.path()).with_active_session_id(session_id),
        );
        for path in ["batch-noop.txt", "batch-missing.txt", "batch-ambiguous.txt"] {
            executor.read_file(&serde_json::json!({"path": path}));
        }
        executor
            .journal_turn_index
            .store(21, std::sync::atomic::Ordering::Relaxed);
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                ask_user_request_tx: None,
                approval_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );
        let request = |request_id: &str, tool: &str, args: serde_json::Value| ToolBatchRequest {
            work_attribution: None,
            admitted_skill_names: None,
            session_id: "test-session".to_string(),
            run_id: "test-run".to_string(),
            turn_chain_id: "test-chain".to_string(),
            request_id: request_id.to_string(),
            read_only_execution: false,
            execution_timeout_ms: 300_000,
            command_timeout_cap_ms: Some(300_000),
            execution_deadline_unix_ms: 4_102_444_800_000,
            execution_deadline_at: tokio::time::Instant::now()
                + std::time::Duration::from_millis(300_000),
            tool: tool.to_string(),
            args,
        };
        macro_rules! execute_one {
            ($request:expr) => {
                host.execute_tools_batch(vec![$request])
                    .await
                    .into_iter()
                    .next()
                    .expect("one tool result")
            };
        }

        let first_edit = execute_one!(request(
            "first-edit",
            "str_replace",
            serde_json::json!({
                "path": "first.txt",
                "old_str": "before",
                "new_str": "after-one",
            }),
        ));
        assert_eq!(first_edit.status, "completed", "{}", first_edit.output);
        assert_eq!(
            std::fs::read_to_string(temp.path().join("first.txt")).unwrap(),
            "after-one\n"
        );

        let no_op = execute_one!(request(
            "same-text-no-op",
            "str_replace",
            serde_json::json!({
                "path": "noop.txt",
                "old_str": "same",
                "new_str": "same",
            }),
        ));
        assert_eq!(
            no_op.status, "rejected",
            "no-op must remain a visible tool error"
        );
        let no_op_fields = no_op
            .tool_result_fields
            .as_ref()
            .expect("typed no-op evidence");
        assert_eq!(
            no_op_fields["recovery_evidence"]["cause"].as_str(),
            Some("invalid_arguments")
        );
        assert!(!no_op_fields.contains_key("rollback_state"));
        assert_eq!(
            std::fs::read_to_string(temp.path().join("first.txt")).unwrap(),
            "after-one\n",
            "a no-op correction must not undo the earlier successful edit"
        );

        // No mutation alone does not prove that the tool never started.
        // Keep failures unless the producer explicitly supplies no-start facts.
        let batch_no_op = execute_one!(request(
            "same-file-batch-no-op",
            "str_replace",
            serde_json::json!({
                "path": "batch-noop.txt",
                "edits": [{"old_str": "same", "new_str": "same"}],
            }),
        ));
        assert_eq!(batch_no_op.status, "failed", "batch no-op stays visible");
        let batch_no_op_fields = batch_no_op
            .tool_result_fields
            .as_ref()
            .expect("batch no-op result metadata");
        assert_eq!(
            batch_no_op_fields
                .get("recovery_evidence")
                .and_then(|evidence| evidence.get("cause"))
                .and_then(Value::as_str),
            Some("invalid_arguments"),
            "fields: {batch_no_op_fields:?}; output: {}",
            batch_no_op.output
        );
        assert_eq!(batch_no_op_fields["workspace_mutation_applied"], false);
        assert_eq!(
            std::fs::read_to_string(temp.path().join("first.txt")).unwrap(),
            "after-one\n",
            "same-file batch no-op must preserve the earlier edit"
        );

        let batch_missing_anchor = execute_one!(request(
            "same-file-batch-missing-anchor",
            "str_replace",
            serde_json::json!({
                "path": "batch-missing.txt",
                "edits": [{"old_str": "UNIQUE_BATCH_ANCHOR_NOT_PRESENT", "new_str": "replacement"}],
            }),
        ));
        assert_eq!(batch_missing_anchor.status, "failed");
        assert_eq!(
            batch_missing_anchor.tool_result_fields.as_ref().unwrap()["recovery_evidence"]["cause"]
                .as_str(),
            Some("invalid_arguments")
        );
        assert_eq!(
            batch_missing_anchor.tool_result_fields.as_ref().unwrap()["workspace_mutation_applied"],
            false
        );
        assert_eq!(
            std::fs::read_to_string(temp.path().join("batch-missing.txt")).unwrap(),
            "current bytes\n",
            "the rejected batch must leave its target unchanged"
        );

        let batch_ambiguous_anchor = execute_one!(request(
            "same-file-batch-ambiguous-anchor",
            "str_replace",
            serde_json::json!({
                "path": "batch-ambiguous.txt",
                "edits": [{"old_str": "repeat", "new_str": "changed"}],
            }),
        ));
        assert_eq!(batch_ambiguous_anchor.status, "failed");
        assert_eq!(
            batch_ambiguous_anchor.tool_result_fields.as_ref().unwrap()["recovery_evidence"]["cause"]
                .as_str(),
            Some("invalid_arguments")
        );
        assert_eq!(
            batch_ambiguous_anchor.tool_result_fields.as_ref().unwrap()["workspace_mutation_applied"],
            false
        );

        // The per-edit-path form uses the shared multi-path preparer instead
        // of the local same-file batch fast path. Its validation failures
        // must preserve the same no-effect contract.
        for (request_id, path, contents, old_str, new_str) in [
            (
                "per-path-batch-no-op",
                "per-path-noop.txt",
                "same\n",
                "same",
                "same",
            ),
            (
                "per-path-batch-missing-anchor",
                "per-path-missing.txt",
                "current bytes\n",
                "UNIQUE_PER_PATH_ANCHOR_NOT_PRESENT",
                "replacement",
            ),
            (
                "per-path-batch-ambiguous-anchor",
                "per-path-ambiguous.txt",
                "repeat\nother\nrepeat\n",
                "repeat",
                "changed",
            ),
        ] {
            let result = execute_one!(request(
                request_id,
                "str_replace",
                serde_json::json!({
                    "edits": [{"path": path, "old_str": old_str, "new_str": new_str}],
                }),
            ));
            assert_eq!(result.status, "failed", "{request_id}: {}", result.output);
            let fields = result
                .tool_result_fields
                .as_ref()
                .expect("per-path batch validation evidence");
            assert_eq!(
                fields["recovery_evidence"]["cause"].as_str(),
                Some("invalid_arguments"),
                "{request_id}: {fields:?}"
            );
            assert_eq!(fields["workspace_mutation_applied"], false, "{request_id}");
            assert_eq!(
                std::fs::read_to_string(temp.path().join(path)).unwrap(),
                contents,
                "{request_id} must leave its target unchanged"
            );
        }

        let ambiguous = execute_one!(request(
            "ambiguous-anchor",
            "str_replace",
            serde_json::json!({
                "path": "ambiguous.txt",
                "old_str": "repeat-anchor",
                "new_str": "changed-anchor",
            }),
        ));
        assert_eq!(ambiguous.status, "failed");
        let ambiguous_fields = ambiguous
            .tool_result_fields
            .as_ref()
            .expect("typed ambiguity evidence");
        assert_eq!(
            ambiguous_fields["recovery_evidence"]["cause"].as_str(),
            Some("invalid_arguments")
        );
        assert!(!ambiguous_fields.contains_key("rollback_state"));
        assert_eq!(
            std::fs::read_to_string(temp.path().join("first.txt")).unwrap(),
            "after-one\n",
            "an ambiguous anchor must not undo the earlier successful edit"
        );

        let second_edit = execute_one!(request(
            "second-edit",
            "str_replace",
            serde_json::json!({
                "path": "first.txt",
                "old_str": "after-one",
                "new_str": "after-two",
            }),
        ));
        assert_eq!(second_edit.status, "completed", "{}", second_edit.output);

        let missing_anchor = execute_one!(request(
            "missing-anchor",
            "str_replace",
            serde_json::json!({
                "path": "stale.txt",
                "old_str": "UNIQUE_ANCHOR_NOT_PRESENT_7d8af24e8ac248fe9e4f",
                "new_str": "replacement",
            }),
        ));
        assert_eq!(missing_anchor.status, "failed");
        let missing_fields = missing_anchor
            .tool_result_fields
            .as_ref()
            .expect("typed missing-anchor evidence");
        assert_eq!(
            missing_fields["recovery_evidence"]["cause"].as_str(),
            Some("invalid_arguments")
        );
        assert!(!missing_fields.contains_key("rollback_state"));
        assert_eq!(
            std::fs::read_to_string(temp.path().join("first.txt")).unwrap(),
            "after-two\n",
            "a missing anchor must not undo successful edits from this turn"
        );
        assert!(
            boundary_events(session_id)
                .iter()
                .all(|event| { event.event_type != JournalEventType::ExecutionBoundaryAborted })
        );

        // A failed command can have partial effects; both those effects and
        // earlier successful edits remain available for the next attempt.
        let ambiguous_failure = execute_one!(request(
            "effectful-bash-failure",
            "bash",
            serde_json::json!({
                "command": "printf 'side effect\\n' > shell-effect.txt; exit 1",
            }),
        ));
        assert_eq!(ambiguous_failure.status, "failed");
        assert_eq!(
            std::fs::read_to_string(temp.path().join("first.txt")).unwrap(),
            "after-two\n",
        );
        assert_eq!(
            std::fs::read_to_string(temp.path().join("shell-effect.txt")).unwrap(),
            "side effect\n",
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn repeated_read_file_observes_same_mtime_content_change() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let file = temp.path().join("cached.txt");
        std::fs::write(&file, "v1\n").expect("seed");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));

        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let first = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-read-1",
                "read_file",
                (serde_json::json!({"path": "cached.txt"})).clone(),
            ))
            .await;
        assert!(first.output.contains("v1"), "{}", first.output);

        let original_mtime = std::fs::metadata(&file)
            .and_then(|metadata| metadata.modified())
            .expect("original mtime");
        std::fs::write(&file, "v2\n").expect("update");
        std::fs::File::options()
            .write(true)
            .open(&file)
            .and_then(|file| file.set_modified(original_mtime))
            .expect("restore mtime to exercise content validation");
        assert_eq!(
            std::fs::metadata(&file).unwrap().modified().unwrap(),
            original_mtime,
            "metadata is unchanged while file contents changed"
        );

        let second = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-read-2",
                "read_file",
                (serde_json::json!({"path": "cached.txt"})).clone(),
            ))
            .await;
        assert!(second.output.contains("v2"), "{}", second.output);
        assert!(
            !second.output.contains("v1"),
            "stale cache should not replay old file contents: {}",
            second.output
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn edge_read_emits_matching_tool_completed_event() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let file = temp.path().join("cached.txt");
        std::fs::write(&file, "v1\n").expect("seed");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));
        let read_args = serde_json::json!({"path": "cached.txt"});
        let (event_tx, mut event_rx) = chat_stream::stream_event_channel();
        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: Some(event_tx),
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        host.on_accum_update(&ChatTurnSseAccum {
            run_id: Some("cache-root".into()),
            ..Default::default()
        });
        while event_rx.try_recv().is_ok() {}
        let result = host
            .execute_tools_batch(vec![ToolBatchRequest {
                work_attribution: None,
                admitted_skill_names: None,
                session_id: "cache-session".into(),
                run_id: "cache-root".into(),
                turn_chain_id: "cache-chain".into(),
                request_id: "cache-read-hit".into(),
                read_only_execution: false,
                execution_timeout_ms: 300_000,
                command_timeout_cap_ms: None,
                execution_deadline_unix_ms: 4_102_444_800_000,
                execution_deadline_at: tokio::time::Instant::now()
                    + std::time::Duration::from_millis(300_000),
                tool: "read_file".into(),
                args: read_args,
            }])
            .await
            .remove(0);
        assert_eq!(result.status, "completed");
        assert!(result.output.contains("v1"), "{}", result.output);

        let started = event_rx.try_recv().expect("tool started event");
        let completed = event_rx.try_recv().expect("tool completed event");
        match started {
            chat_stream::StreamEvent::ToolStarted {
                name, tool_use_id, ..
            } => {
                assert_eq!(name, "read_file");
                assert_eq!(tool_use_id, "cache-read-hit");
            }
            other => panic!("expected ToolStarted, got {other:?}"),
        }
        match completed {
            chat_stream::StreamEvent::ToolCompleted {
                name,
                status,
                output,
                tool_use_id,
                ..
            } => {
                assert_eq!(name, "read_file");
                assert_eq!(status, "completed");
                assert_eq!(tool_use_id, "cache-read-hit");
                assert!(output.as_deref().is_some_and(|text| text.contains("v1")));
            }
            other => panic!("expected ToolCompleted, got {other:?}"),
        }
        assert!(
            event_rx.try_recv().is_err(),
            "read should emit exactly start and completion"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn successful_write_file_is_visible_to_repeated_read() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let file = temp.path().join("cached.txt");
        std::fs::write(&file, "v1\n").expect("seed");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));

        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let read_args = serde_json::json!({"path": "cached.txt"});
        let initial = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-read-1",
                "read_file",
                (read_args).clone(),
            ))
            .await;
        assert!(initial.output.contains("v1"), "{}", initial.output);
        let write = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-write-1",
                "write_file",
                (serde_json::json!({"path": "cached.txt", "content": "v2\n"})).clone(),
            ))
            .await;
        assert_eq!(write.status, "completed", "{}", write.output);
        let reread = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-read-2",
                "read_file",
                (read_args).clone(),
            ))
            .await;
        assert!(reread.output.contains("v2"), "{}", reread.output);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn successful_str_replace_is_visible_to_repeated_read() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let file = temp.path().join("cached.txt");
        std::fs::write(&file, "alpha\n").expect("seed");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));

        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let read_args = serde_json::json!({"path": "cached.txt"});
        let initial = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-read-alpha",
                "read_file",
                (read_args).clone(),
            ))
            .await;
        assert!(initial.output.contains("alpha"), "{}", initial.output);
        let replace = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-replace-1",
                "str_replace",
                (serde_json::json!({
                    "path": "cached.txt",
                    "old_str": "alpha",
                    "new_str": "omega"
                }))
                .clone(),
            ))
            .await;
        assert_eq!(replace.status, "completed", "{}", replace.output);
        let reread = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "cache-read-3",
                "read_file",
                (read_args).clone(),
            ))
            .await;
        assert!(reread.output.contains("omega"), "{}", reread.output);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn execute_tool_blocks_name_based_process_kill_for_bash() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("thin client");
        let temp = tempdir().expect("tempdir");
        let executor = std::sync::Arc::new(crate::edge_tools::ToolExecutor::new(temp.path()));

        let mut host = CliSseStreamHost::from_edge_ctx(
            EdgeSseContext {
                api: &api,
                token: "tok",
                executor_id: "edge-test",
                executor: std::sync::Arc::clone(&executor),
                render_policy: RenderPolicy::Silent,
                perm_manager: None,
                cancel_token: None,
                stream_event_tx: None,
                stream_event_sink: None,
                approval_request_tx: None,
                ask_user_request_tx: None,
                skill_resolver: None,
                compensate_non_file_on_failure: false,

                incremental_state: None,
                request_session_execution_lease: None,
            },
            80,
            false,
        );

        let result = host
            .execute_tool(&parallel_batch_request(
                "direct",
                "bash-pkill-blocked",
                "bash",
                (serde_json::json!({"command": "pkill -f http.server"})).clone(),
            ))
            .await;

        assert_eq!(result.status, "rejected");
        assert!(
            result.output.contains(
                "name-based process killing commands (`pkill` / `killall`) are not allowed"
            ),
            "{}",
            result.output
        );
    }

    // ── sync_incremental_accum / sync_incremental_tool_result ──────────
    //
    // These methods live on the private CliSseStreamHost. Because the host
    // is too complex to construct in tests, we exercise the pure logic by
    // calling IncrementalTurnState directly with the same filter/guard
    // patterns used in the production code paths.

    fn toy_accum(full_text: &str) -> ChatTurnSseAccum {
        ChatTurnSseAccum {
            full_text: full_text.into(),
            ..Default::default()
        }
    }

    fn toy_accum_with_ids(full_text: &str, session_id: &str, run_id: &str) -> ChatTurnSseAccum {
        ChatTurnSseAccum {
            full_text: full_text.into(),
            session_id: Some(session_id.into()),
            run_id: Some(run_id.into()),
            ..Default::default()
        }
    }

    #[test]
    fn sync_incremental_accum() {
        let state = IncrementalTurnState::default();
        // updates text even without ids
        sync_incremental_accum_state(&state, &toy_accum("Hello SSE"));
        assert_eq!(state.snapshot().partial_text, "Hello SSE");

        // set session and run ids: first wins
        let state = IncrementalTurnState::default();
        sync_incremental_accum_state(&state, &toy_accum_with_ids("Hello", "sess-a", "run-1"));
        sync_incremental_accum_state(
            &state,
            &toy_accum_with_ids("Hello, world!", "sess-b", "run-2"),
        );
        let snap = state.snapshot();
        assert_eq!(snap.session_id.as_deref(), Some("sess-a"));
        assert_eq!(snap.run_id.as_deref(), Some("run-1"));
        assert_eq!(snap.partial_text, "Hello, world!");

        // empty session_id is skipped
        let state = IncrementalTurnState::default();
        sync_incremental_accum_state(
            &state,
            &ChatTurnSseAccum {
                session_id: Some(String::new()),
                run_id: Some("run-1".into()),
                full_text: "data".into(),
                ..Default::default()
            },
        );
        assert!(
            state.snapshot().session_id.is_none(),
            "empty session_id must be filtered out"
        );
        assert_eq!(state.snapshot().run_id.as_deref(), Some("run-1"));

        // empty run_id is skipped
        let state = IncrementalTurnState::default();
        sync_incremental_accum_state(
            &state,
            &ChatTurnSseAccum {
                session_id: Some("sess-a".into()),
                run_id: Some(String::new()),
                full_text: "data".into(),
                ..Default::default()
            },
        );
        assert_eq!(state.snapshot().session_id.as_deref(), Some("sess-a"));
        assert!(
            state.snapshot().run_id.is_none(),
            "empty run_id must be filtered out"
        );

        // token guarded by has_usage
        let state = IncrementalTurnState::default();
        let mut accum = toy_accum("data");
        accum.prompt_tokens = 999;
        accum.completion_tokens = 888;
        accum.cache_read_tokens = 777;
        accum.cache_creation_tokens = 666;
        accum.has_usage = false;
        sync_incremental_accum_state(&state, &accum);
        let snap = state.snapshot();
        assert_eq!(snap.prompt_tokens, 0);
        assert_eq!(snap.completion_tokens, 0);
        assert_eq!(snap.cache_read_tokens, 0);
        assert_eq!(snap.cache_creation_tokens, 0);

        // sets tokens when has_usage=true
        let state = IncrementalTurnState::default();
        let mut accum = toy_accum("data");
        accum.prompt_tokens = 300;
        accum.completion_tokens = 200;
        accum.cache_read_tokens = 50;
        accum.cache_creation_tokens = 0;
        accum.has_usage = true;
        accum.current_request_usage = Some(astra_turn_types::RequestTokenUsage {
            fresh_input_tokens: 300,
            cache_read_tokens: 50,
            cache_creation_tokens: 0,
            output_tokens: 200,
        });
        sync_incremental_accum_state(&state, &accum);
        let snap = state.snapshot();
        assert_eq!(snap.prompt_tokens, 300);
        assert_eq!(snap.completion_tokens, 200);
        assert_eq!(snap.cache_read_tokens, 50);
        assert_eq!(snap.cache_creation_tokens, 0);

        // A server-owned terminal aggregate must remain cumulative even when
        // the accumulator still carries the last physical request usage.
        let state = IncrementalTurnState::default();
        let mut accum = toy_accum("data");
        accum.usage_is_run_total = true;
        accum.has_usage = true;
        accum.prompt_tokens = 42_000;
        accum.completion_tokens = 12_000;
        accum.cache_read_tokens = 95_000;
        accum.cache_creation_tokens = 8_000;
        accum.current_request_usage = Some(astra_turn_types::RequestTokenUsage {
            fresh_input_tokens: 1,
            cache_read_tokens: 2,
            cache_creation_tokens: 3,
            output_tokens: 4,
        });
        accum.server_execution_summary = Some(
            astra_turn_core::chat_turn_sse_dispatch::ServerLoopExecutionSummary {
                tool_calls_count: 9,
                observation_tool_calls_count: 0,
                tools_used: vec!["bash".to_string()],
                llm_rounds: 3,
                tool_ledger_receipt: Default::default(),
                token_usage_coverage: Some(
                    astra_turn_core::chat_turn_sse_dispatch::TokenUsageCoverage {
                        attempts: 3,
                        provider_reported: 2,
                        unavailable: 1,
                    },
                ),
                runtime_feedback: None,
            },
        );
        sync_incremental_accum_state(&state, &accum);
        let snap = state.snapshot();
        assert_eq!(snap.prompt_tokens, 42_000);
        assert_eq!(snap.completion_tokens, 12_000);
        assert_eq!(snap.tool_calls_count, 9);
        assert_eq!(snap.llm_rounds, Some(3));
        assert_eq!(snap.token_usage_coverage.provider_reported, 2);

        // A later ordinary accumulator replay must not lower the already
        // captured run-total lower bound.
        let mut stale = toy_accum("data");
        stale.has_usage = true;
        stale.prompt_tokens = 1;
        stale.completion_tokens = 2;
        stale.cache_read_tokens = 3;
        stale.cache_creation_tokens = 4;
        stale.current_request_usage = Some(astra_turn_types::RequestTokenUsage {
            fresh_input_tokens: 1,
            cache_read_tokens: 3,
            cache_creation_tokens: 4,
            output_tokens: 2,
        });
        sync_incremental_accum_state(&state, &stale);
        let snap = state.snapshot();
        assert_eq!(snap.prompt_tokens, 42_000);
        assert_eq!(snap.completion_tokens, 12_000);
        assert_eq!(snap.cache_read_tokens, 95_000);
        assert_eq!(snap.cache_creation_tokens, 8_000);
    }

    #[test]
    fn sync_incremental_tool_result() {
        for (tool, output, canonical) in [
            ("read_file", "pub fn main() {}", "pub fn main() {}"),
            ("bash", "first\r\nsecond\r\n", "first\r\nsecond\r\n"),
            (
                "write_file",
                r#"{"status":"written","_cli_unified_diff":"UI diff"}"#,
                r#"{"status":"written"}"#,
            ),
            (
                "str_replace",
                "Updated\n<<<ASTRA_UNIFIED_DIFF>>>\nUI diff\n<<<END_ASTRA_UNIFIED_DIFF>>>\n",
                "Updated",
            ),
            (
                "multi_edit",
                "Updated\n<<<ASTRA_UNIFIED_DIFF>>>\nUI diff\n<<<END_ASTRA_UNIFIED_DIFF>>>\n",
                "Updated",
            ),
        ] {
            let state = IncrementalTurnState::default();
            let result = EdgeToolExecResult {
                work_attribution: None,
                execution_completion: None,
                request_id: "req-1".into(),
                tool: tool.into(),
                args: serde_json::json!({"path": "lib.rs"}),
                output: output.into(),
                tool_result_fields: None,
                status: "completed".into(),
                duration_ms: 42,
            };
            sync_incremental_tool_result_state(&state, &result);
            let snap = state.snapshot();
            assert_eq!(snap.tool_call_records.len(), 1);
            let record = &snap.tool_call_records[0];
            assert_eq!(record.tool_call_id.as_deref(), Some("req-1"));
            assert_eq!(record.name, tool);
            assert!(record.ok);
            assert_eq!(record.ms, 42);
            assert_eq!(
                record.effective_disposition(),
                astra_services::session_journal::ToolCallDisposition::Executed
            );
            assert_eq!(record.result_full.as_deref(), Some(canonical));
            assert_eq!(record.result_preview.as_deref(), Some(canonical));
            assert_eq!(record.output_bytes, Some(canonical.len() as u32));
            assert_eq!(snap.tools_used, vec![tool]);
            assert_eq!(
                result.output, output,
                "UI/callback output remains unchanged"
            );
        }

        // error status records error
        let state = IncrementalTurnState::default();
        sync_incremental_tool_result_state(
            &state,
            &EdgeToolExecResult {
                work_attribution: None,
                execution_completion: None,
                request_id: "req-err".into(),
                tool: "bash".into(),
                args: serde_json::json!({"command": "rm -rf /"}),
                output: "Permission denied".into(),
                tool_result_fields: None,
                status: "permission_denied".into(),
                duration_ms: 1,
            },
        );
        let snap = state.snapshot();
        assert_eq!(snap.tool_call_records.len(), 1);
        assert!(!snap.tool_call_records[0].ok);
        assert_eq!(
            snap.tool_call_records[0].error.as_deref(),
            Some("status=permission_denied\nPermission denied")
        );
        let record = &snap.tool_call_records[0];
        assert_eq!(record.result_full.as_deref(), record.error.as_deref());
        assert_eq!(record.result_preview.as_deref(), record.error.as_deref());
        assert_eq!(
            record.output_bytes,
            Some("status=permission_denied\nPermission denied".len() as u32)
        );
        assert_eq!(snap.tools_used, vec!["bash"]);

        // skipped status is protective deduplication, not a failed tool call
        let state = IncrementalTurnState::default();
        sync_incremental_tool_result_state(
            &state,
            &EdgeToolExecResult {
                work_attribution: None,
                execution_completion: None,
                request_id: "req-skip".into(),
                tool: "read_file".into(),
                args: serde_json::json!({"path": "lib.rs"}),
                output: "Duplicate call skipped.".into(),
                tool_result_fields: Some(crate::edge_tools::nonexecuted_tool_result_fields(
                    astra_services::session_journal::ToolCallDisposition::Suppressed,
                )),
                status: "skipped".into(),
                duration_ms: 0,
            },
        );
        let snap = state.snapshot();
        assert_eq!(snap.tool_call_records.len(), 1);
        assert!(snap.tool_call_records[0].ok);
        assert!(snap.tool_call_records[0].error.is_none());
        assert_eq!(
            snap.tool_call_records[0].effective_disposition(),
            astra_services::session_journal::ToolCallDisposition::Suppressed
        );
        assert_eq!(snap.tools_used, vec!["read_file"]);
    }

    #[test]
    fn sync_incremental_tool_result_preserves_typed_rejection_evidence() {
        let state = IncrementalTurnState::default();
        sync_incremental_tool_result_state(
            &state,
            &EdgeToolExecResult {
                work_attribution: None,
                execution_completion: None,
                request_id: "req-invalid-git".into(),
                tool: "git".into(),
                args: serde_json::json!({"action": "diff", "path": "missing.rs"}),
                output: "invalid request".into(),
                tool_result_fields: Some(serde_json::Map::from_iter([
                    ("error_kind".into(), serde_json::json!("tool_invalid_args")),
                    ("disposition".into(), serde_json::json!("rejected")),
                    ("result_class".into(), serde_json::json!("validation_error")),
                ])),
                status: "failed".into(),
                duration_ms: 0,
            },
        );

        let mut snapshot = state.snapshot();
        let record = snapshot.tool_call_records.remove(0);
        assert_eq!(
            record.error_kind,
            Some(astra_core::ErrorKind::ToolInvalidArgs)
        );
        assert_eq!(
            record.effective_disposition(),
            astra_services::session_journal::ToolCallDisposition::Rejected
        );
        assert_eq!(record.result_class.as_deref(), Some("validation_error"));
    }
}

#[cfg(test)]
mod no_color_tests;
