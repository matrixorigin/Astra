use std::sync::Arc;
use std::time::Instant;

use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::server::runtime_tool_executor::ConcurrentToolDispatch;
use crate::server::tool_execution_binding::ToolExecutionRequest;
use crate::server::tool_execution_service::ToolExecutionService;
use crate::server::tool_local_transport::{RuntimeToolExecutionResult, ServerLocalToolTransport};
use crate::server::tool_route_boundary::ToolRouteBoundary;
use crate::server::tool_route_selection::ToolExecutionRouteKind;
use crate::server::tool_work_surface_events::{
    WorkSurfaceEventEmitter, agent_waiting_event, executor_blocked_events,
};
use astra_server_types::{
    WORK_TASK_BOARD_UPDATE_EVENT_TYPE, WORK_TASK_BOARD_UPDATE_SCHEMA_VERSION, WorkTaskBoardUpdateV1,
};
use astra_turn_core::capability::Capability;
use astra_turn_core::tool::registry::meta::tool_meta;

/// Observes the canonical runtime route boundary used by every local tool
/// transport.  The observer is deliberately separate from work-surface SSE
/// delivery: the latter is a client projection, while Explain needs the
/// actual dispatch and result custody boundary even when that projection is
/// sent through the lifecycle fanout channel.
pub(crate) trait ToolRouteObserver: Send + Sync {
    fn note_dispatch_started(&self, boundary: &ToolRouteBoundary, started_at: Instant);

    /// A route may fail before transport handoff. Report its result without
    /// inventing a dispatch timestamp or execution duration.
    fn note_route_finished(
        &self,
        boundary: &ToolRouteBoundary,
        result: &astra_tools::ToolResult,
        finished_at: Instant,
    );
}

pub(crate) struct ToolRouteRuntimeContext<'a, L>
where
    L: ServerLocalToolTransport<RuntimeToolExecutionResult> + ?Sized,
{
    pub(crate) execution_service: &'a ToolExecutionService,
    pub(crate) local_transport: &'a L,
    pub(crate) work_surface_events: &'a WorkSurfaceEventEmitter,
    pub(crate) binding_fields: Map<String, Value>,
    pub(crate) cancel_token: Option<Arc<CancellationToken>>,
    pub(crate) route_observer: Option<Arc<dyn ToolRouteObserver>>,
}

pub(crate) struct ExecutedToolRoute {
    pub(crate) boundary: ToolRouteBoundary,
    pub(crate) result: astra_tools::ToolResult,
    pub(crate) accepted_send: Option<crate::orchestration::agent_tool::AcceptedAgentSend>,
    pub(crate) agent_delivery: Option<crate::orchestration::agent_tool::AgentDelivery>,
}

pub(crate) async fn execute_tool_route_before_completion_events<L>(
    context: &ToolRouteRuntimeContext<'_, L>,
    request: ToolExecutionRequest,
    route: ToolExecutionRouteKind,
    batch: Option<&mut ConcurrentToolDispatch>,
) -> ExecutedToolRoute
where
    L: ServerLocalToolTransport<RuntimeToolExecutionResult> + ?Sized,
{
    let mut boundary = ToolRouteBoundary::new(request, route);
    emit_optional_work_surface_event(
        context.work_surface_events,
        &context.binding_fields,
        boundary.routing_decision_event(),
        "work-surface tool routing event channel unavailable",
    )
    .await;
    emit_optional_work_surface_event(
        context.work_surface_events,
        &context.binding_fields,
        boundary.transport_started_event(),
        "work-surface tool start event channel unavailable",
    )
    .await;

    let mut dispatch_start = None;
    let RuntimeToolExecutionResult {
        mut result,
        accepted_send,
        agent_delivery,
    } = context
        .execution_service
        .execute_boundary_with_cancel(
            &boundary,
            context.local_transport,
            context.cancel_token.clone(),
            batch,
            || {
                let started = tokio::time::Instant::now().into_std();
                dispatch_start = Some((started, astra_pipeline::step_protocol::epoch_ms()));
                if let Some(observer) = context.route_observer.as_deref() {
                    observer.note_dispatch_started(&boundary, started);
                }
            },
        )
        .await;
    let finished = tokio::time::Instant::now().into_std();
    if let Some((started_at, started_at_ms)) = dispatch_start {
        boundary.dispatch = Some(crate::server::tool_route_boundary::ToolDispatchTiming {
            started_at,
            started_at_ms,
        });
        boundary.duration_ms = Some(finished.duration_since(started_at).as_millis() as u64);
    }
    if let Some(observer) = context.route_observer.as_deref() {
        observer.note_route_finished(&boundary, &result, finished);
    }

    if route == ToolExecutionRouteKind::EdgeBound {
        boundary.duration_ms = result
            .metadata
            .as_mut()
            .and_then(|fields| fields.remove("edge_execution_ms"))
            .and_then(|value| value.as_u64());
    }
    boundary.attach_binding_metadata(&mut result, context.execution_service.tool_registry());
    ExecutedToolRoute {
        boundary,
        result,
        accepted_send,
        agent_delivery,
    }
}

pub(crate) async fn emit_tool_route_completion_events(
    work_surface_events: &WorkSurfaceEventEmitter,
    binding_fields: &Map<String, Value>,
    session_id: &str,
    boundary: &ToolRouteBoundary,
    result: &astra_tools::ToolResult,
    duration_ms: u64,
) {
    let terminal_binding_fields = boundary.route_fields().unwrap_or(binding_fields);
    emit_optional_work_surface_event(
        work_surface_events,
        terminal_binding_fields,
        boundary.transport_finished_event(result, duration_ms),
        "work-surface tool transport completion event channel unavailable",
    )
    .await;
    emit_tool_result_status_events(
        work_surface_events,
        terminal_binding_fields,
        session_id,
        boundary.request(),
        result,
    )
    .await;
    emit_optional_work_surface_event(
        work_surface_events,
        terminal_binding_fields,
        boundary.tool_call_end_event(result, duration_ms),
        "work-surface tool completion event channel unavailable",
    )
    .await;
}

pub(crate) async fn emit_tool_result_status_events(
    work_surface_events: &WorkSurfaceEventEmitter,
    binding_fields: &Map<String, Value>,
    session_id: &str,
    request: &ToolExecutionRequest,
    result: &astra_tools::ToolResult,
) {
    if let Some(events) = executor_blocked_events(session_id, request, result) {
        work_surface_events
            .emit(
                events.executor_status_changed,
                binding_fields,
                "work-surface executor status event channel unavailable",
            )
            .await;
        work_surface_events
            .emit(
                events.run_blocked,
                binding_fields,
                "work-surface run blocked event channel unavailable",
            )
            .await;
    }
    if let Some(event) = agent_waiting_event(request, result) {
        work_surface_events
            .emit(
                event,
                binding_fields,
                "work-surface agent waiting event channel unavailable",
            )
            .await;
    }
}

/// Project a canonical successful Work lifecycle result into its dedicated
/// event-plane representation. This is deliberately capability-gated rather
/// than keyed by a list of tool names: only registered Work-lifecycle tools
/// may publish a board update, and clients receive the already-typed update
/// directly.
///
/// The caller owns the success and canonical-commit checks. Keeping this
/// conversion independent of a particular executor makes the projection work
/// identically for Server, Edge, and Edge+Server result paths.
pub(crate) fn committed_work_task_board_event(
    session_id: &str,
    tool_name: &str,
    tool_call_id: Option<&str>,
    output: &str,
) -> Option<Map<String, Value>> {
    if !tool_meta(tool_name).is_some_and(|meta| meta.requires.contains(&Capability::WorkLifecycle))
    {
        return None;
    }
    let output: Value = serde_json::from_str(output).ok()?;
    let update: WorkTaskBoardUpdateV1 =
        serde_json::from_value(output.get("task_board_update")?.clone()).ok()?;
    if update.schema_version != WORK_TASK_BOARD_UPDATE_SCHEMA_VERSION {
        return None;
    }

    let mut event = Map::new();
    event.insert(
        "type".to_string(),
        Value::String(WORK_TASK_BOARD_UPDATE_EVENT_TYPE.to_string()),
    );
    event.insert(
        "session_id".to_string(),
        Value::String(session_id.to_string()),
    );
    event.insert(
        "task_board_update".to_string(),
        serde_json::to_value(update).ok()?,
    );
    if let Some(tool_call_id) = tool_call_id.map(str::trim).filter(|id| !id.is_empty()) {
        event.insert(
            "tool_call_id".to_string(),
            Value::String(tool_call_id.to_string()),
        );
    }
    Some(event)
}

async fn emit_optional_work_surface_event(
    work_surface_events: &WorkSurfaceEventEmitter,
    binding_fields: &Map<String, Value>,
    event: Option<Map<String, Value>>,
    unavailable_label: &str,
) {
    if let Some(event) = event {
        work_surface_events
            .emit(event, binding_fields, unavailable_label)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tool_execution_binding::ExecutionBindingState;
    use serde_json::json;

    fn valid_task_board_update() -> Value {
        json!({
            "schema_version": 1,
            "work_id": "work-1",
            "branch_id": "main",
            "kind": "snapshot",
            "goal": "Deliver the change",
            "graph_revision": 1,
            "tasks": [{
                "item_id": "task-1",
                "item_revision": 1,
                "objective": "Implement",
                "expected_result": "Verified change",
                "declaration_state": "active",
                "execution_status": "running",
                "delivery_status": "unreported",
                "delivery_summary": null,
                "blocker_kind": null,
                "unavailable_capabilities": []
            }]
        })
    }

    #[test]
    fn committed_work_lifecycle_result_emits_a_typed_board_event() {
        let output = json!({"status": "started", "task_board_update": valid_task_board_update()})
            .to_string();

        let event =
            committed_work_task_board_event("session-1", "start_work", Some("call-work"), &output)
                .expect("durable Work result must project to the event plane");
        assert_eq!(event["type"], WORK_TASK_BOARD_UPDATE_EVENT_TYPE);
        assert_eq!(event["session_id"], "session-1");
        assert_eq!(event["task_board_update"]["work_id"], "work-1");
        assert_eq!(event["tool_call_id"], "call-work");
    }

    #[test]
    fn ordinary_tool_output_cannot_publish_a_work_board_event() {
        let output = json!({"task_board_update": valid_task_board_update()}).to_string();

        assert!(
            committed_work_task_board_event("session-1", "bash", Some("call-bash"), &output)
                .is_none()
        );
    }

    #[tokio::test]
    async fn status_events_emit_agent_waiting_event() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let mut emitter = WorkSurfaceEventEmitter::new("session-1");
        emitter.set_tx(tx);
        let mut binding_fields = Map::new();
        binding_fields.insert(
            "transport".to_string(),
            Value::String("server_local".into()),
        );

        let result = astra_tools::ToolResult::text(
            json!({
                "status": "waiting",
                "agent_id": "reviewer-1",
                "reason": "executor_offline"
            })
            .to_string(),
        );

        let request = ExecutionBindingState::server_sandbox(".").tool_execution_request(
            "user-1",
            "session-1",
            "agent",
            &json!({"_tool_call_id": "call-agent"}),
        );

        emit_tool_result_status_events(&emitter, &binding_fields, "session-1", &request, &result)
            .await;

        let event = rx.try_recv().expect("agent waiting event should emit");
        assert_eq!(event["type"], "agent_waiting");
        assert_eq!(event["agent_id"], "reviewer-1");
        assert_eq!(event["reason"], "executor_offline");
        assert_eq!(event["transport"], "server_local");
    }
}
