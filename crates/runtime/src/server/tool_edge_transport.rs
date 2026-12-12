use std::sync::Arc;
use std::time::Duration;

use astra_server_types::edge_connection_pool::EdgeInvocationDeliveryError;
use astra_server_types::edge_ws_protocol::{
    ManagedEdgeRegistration, RuntimeProcessAuthorizationContext, RuntimeProductConnection,
};
use astra_services::multi_agent::EdgeDispatchIdentity;
use astra_services::multi_agent::edge_dispatch::{
    EDGE_DISPATCH_CANCELLED_REASON, EDGE_EXACT_RESULT_READS, EdgeDispatchServerReceipt,
    EdgeDispatchServerReceiptKind, EdgeDispatchService,
};
use base64::Engine;
use hmac::Mac;
use serde_json::{Map, Value};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use super::tool_edge_selection::{select_capable_connected_edge, select_capable_edge_agent};
use super::tool_execution_binding::{ExecutorStatus, ToolExecutionRequest, ToolTransportKind};
use super::tool_transport_errors::{
    attach_route_unavailable_metadata, capability_denied_result, edge_unavailable_message,
};
use super::tool_transport_metadata::{
    RUN_BLOCKED_REASON_EXECUTOR_OFFLINE, RUN_BLOCKED_REASON_TRANSPORT_DISCONNECTED,
    RUN_BLOCKED_REASON_TRANSPORT_UNAVAILABLE, TOOL_ERROR_KIND_ROUTE_MISMATCH,
    TOOL_ERROR_KIND_TOOL_TIMEOUT, attach_runtime_error_metadata, attach_runtime_policy_metadata,
    attach_runtime_result_binding, binding_event_fields, cancelled_runtime_tool_result,
};
use super::tool_transport_plan::{EdgeBoundExecutionPlan, EdgeTransportAttempt};

const EDGE_CANCELLATION_SETTLEMENT_BUDGET: Duration = Duration::from_millis(250);

pub(crate) async fn execute_edge_bound(
    request: ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    edge_connection_pool: Option<astra_server_types::edge_connection_pool::EdgeConnectionPool>,
    edge_dispatch_service: Option<Arc<dyn astra_services::multi_agent::EdgeDispatchService>>,
    edge_registry_service: Option<Arc<dyn astra_services::multi_agent::EdgeRegistryService>>,
    tool_registry: &astra_runtime_env::ToolRegistry,
    cancel_token: Option<Arc<CancellationToken>>,
) -> astra_tools::ToolResult {
    if cancel_token
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return cancelled_runtime_tool_result(&request, binding, request.executor.transport);
    }
    if matches!(request.executor.status, ExecutorStatus::Offline) {
        return edge_unavailable_result(&request, binding);
    }
    // Ledger work belongs to the CLI callback lane. Never substitute a
    // registered runner or durable relay when that selected lane is absent.
    if request.executor.transport == ToolTransportKind::EdgeLedger {
        return edge_transport_failure_result(
            &request, binding,
            vec!["CLI callback delivery is unavailable; Ledger tools cannot use a remote Edge transport".into()],
            None,
        );
    }
    let plan = match EdgeBoundExecutionPlan::try_from_request_with_binding(&request, binding) {
        Ok(plan) => plan,
        Err(error) => {
            return astra_tools::ToolResult::error(format!(
                "edge invocation identity is incomplete: {error}"
            ));
        }
    };
    if plan.runtime_process_authorization_required()
        && plan.runtime_process_authorization().is_none()
    {
        return edge_admission_rejected_result(
            &request,
            binding,
            "process-authorization",
            "runtime process authorization context is unavailable",
        );
    }
    if plan.runtime_edge_dispatch_authorization_required()
        && plan.runtime_edge_dispatch_authorization().is_none()
    {
        return edge_admission_rejected_result(
            &request,
            binding,
            "edge-authorization",
            "provider executor authorization context is unavailable",
        );
    }
    tracing::debug!(
        target: "astra_runtime::edge_dispatch_diag",
        tool = %request.tool_name,
        user_id = %request.user_id,
        run_id = %request.run_id,
        request_id = %plan.dispatch_request_id(),
        selected_executor_id = ?plan.selected_executor_id(),
        executor_transport = ?request.executor.transport,
        executor_status = ?request.executor.status,
        "edge_dispatch: begin edge-bound tool execution"
    );

    let mut diagnostics = Vec::new();
    // The database-backed dispatch is the authoritative production path: it
    // records intent before socket delivery and can accept a replayed result
    // after either endpoint reconnects. Once it may have dispatched, never
    // fall through to another transport and duplicate an external effect.
    if !plan.requires_live_provider_interaction()
        && !matches!(
            plan.approved_bash_write().map(|scope| &scope.authority),
            Some(astra_turn_types::ProtectedBashWriteAuthority::ProviderRegistration { .. })
        )
        && plan.runtime_process_authorization().is_none()
        && plan.runtime_edge_dispatch_authorization().is_none()
    {
        match try_edge_dispatch(
            &request,
            binding,
            &plan,
            edge_dispatch_service.clone(),
            edge_registry_service.as_ref(),
            tool_registry,
            cancel_token.clone(),
        )
        .await
        {
            EdgeTransportAttempt::Delivered(result) => return result,
            EdgeTransportAttempt::AdmissionRejected(error) => {
                return edge_admission_rejected_result(&request, binding, "edge-dispatch", &error);
            }
            EdgeTransportAttempt::AdmissionOutcomeUnknown(error) => {
                diagnostics.push(format!(
                    "edge-dispatch: admission outcome is unknown: {error}"
                ));
                return edge_transport_failure_result(&request, binding, diagnostics, Some(&error));
            }
            EdgeTransportAttempt::TransportDisconnected(reason) => {
                diagnostics.push(format!("edge-dispatch: {reason}"));
                return edge_transport_failure_result(&request, binding, diagnostics, Some(reason));
            }
            EdgeTransportAttempt::Unavailable(reason) => {
                diagnostics.push(format!("edge-dispatch: {reason}"));
            }
        }
    } else if plan.requires_live_provider_interaction() {
        diagnostics
            .push("edge-dispatch: collaborator stage requires live websocket delivery".to_string());
    } else if plan.runtime_process_authorization().is_some() {
        diagnostics.push(
            "edge-dispatch: process authorization requires live websocket delivery".to_string(),
        );
    } else if plan.runtime_edge_dispatch_authorization().is_some() {
        diagnostics.push(
            "edge-dispatch: provider-authorized executor requires live reauthorization and cannot use durable relay"
                .to_string(),
        );
    }
    let durable_routing = edge_registry_service
        .as_ref()
        .is_some_and(|registry| registry.has_durable_routing());
    match try_edge_websocket(
        &request,
        binding,
        &plan,
        edge_connection_pool.as_ref(),
        edge_dispatch_service.as_ref(),
        durable_routing,
        tool_registry,
        cancel_token.as_deref(),
    )
    .await
    {
        EdgeTransportAttempt::Delivered(result) => return result,
        EdgeTransportAttempt::AdmissionRejected(error) => {
            return edge_admission_rejected_result(&request, binding, "edge-websocket", &error);
        }
        EdgeTransportAttempt::AdmissionOutcomeUnknown(error) => {
            diagnostics.push(format!(
                "edge-websocket: admission outcome is unknown: {error}"
            ));
            return edge_transport_failure_result(&request, binding, diagnostics, Some(&error));
        }
        EdgeTransportAttempt::TransportDisconnected(reason) => {
            diagnostics.push(format!("edge-websocket: {reason}"));
            return edge_transport_failure_result(&request, binding, diagnostics, Some(reason));
        }
        EdgeTransportAttempt::Unavailable(reason) => {
            diagnostics.push(format!("edge-websocket: {reason}"));
        }
    }

    if durable_routing && let Some(dispatch) = edge_dispatch_service.as_deref() {
        match recover_edge_result(&request, binding, &plan, dispatch).await {
            Ok(Some(mut result)) => {
                super::tool_transport_metadata::mark_receipt_reused(&mut result);
                return result;
            }
            Ok(None) => {}
            Err(reason) => {
                diagnostics.push(format!("edge-dispatch: {reason}"));
                return edge_transport_failure_result(&request, binding, diagnostics, Some(reason));
            }
        }
    }
    edge_transport_failure_result(&request, binding, diagnostics, None)
}

async fn recover_edge_result(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    plan: &EdgeBoundExecutionPlan,
    dispatch: &dyn EdgeDispatchService,
) -> Result<Option<astra_tools::ToolResult>, &'static str> {
    // A lost route does not establish whether this invocation already ran.
    let _permit = EDGE_EXACT_RESULT_READS
        .try_acquire()
        .map_err(|_| "retained outcome read budget exhausted")?;
    let observations = tokio::time::timeout(
        Duration::from_secs(1),
        dispatch.inspect_run_dispatches(
            &request.user_id,
            &request.session_id,
            &request.run_id,
            None,
            Some((&request.turn_chain_id, plan.dispatch_request_id())),
        ),
    )
    .await
    .map_err(|_| "retained outcome read timed out")?
    .map_err(|error| {
        tracing::warn!(%error, request_id = %plan.dispatch_request_id(), "Edge outcome read failed");
        "retained outcome read failed"
    })?;
    let row = match observations.as_slice() {
        [] => return Ok(None),
        [row] => row,
        _ => return Err("retained invocation ownership is ambiguous"),
    };
    if row.turn_chain_id != request.turn_chain_id
        || row.request_id != plan.dispatch_request_id()
        || row.tool_name.as_deref() != Some(request.tool_name.as_str())
        || plan
            .selected_executor_id()
            .is_some_and(|edge| edge != row.edge_agent_id)
    {
        return Err("retained invocation does not match the request");
    }
    if !matches!(row.status.as_str(), "completed" | "failed") {
        return Err("retained invocation has no terminal outcome");
    }
    let body = row
        .result_json
        .as_deref()
        .ok_or("retained outcome body unavailable")?;
    let identity = EdgeDispatchIdentity::new(
        &row.edge_owner_user_id,
        &request.session_id,
        &request.run_id,
        &row.turn_chain_id,
        &row.request_id,
    );
    EdgeDispatchReceipts {
        request,
        binding,
        plan,
        identity: &identity,
        edge_agent_id: &row.edge_agent_id,
    }
    .decode(body, ToolTransportKind::EdgeLedger)
    .map(Some)
}

#[allow(clippy::too_many_arguments)]
async fn try_edge_websocket(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    plan: &EdgeBoundExecutionPlan,
    pool: Option<&astra_server_types::edge_connection_pool::EdgeConnectionPool>,
    dispatch: Option<&Arc<dyn astra_services::multi_agent::EdgeDispatchService>>,
    check_registry_generation: bool,
    tool_registry: &astra_runtime_env::ToolRegistry,
    cancel_token: Option<&CancellationToken>,
) -> EdgeTransportAttempt {
    if cancel_token.is_some_and(CancellationToken::is_cancelled) {
        return EdgeTransportAttempt::Delivered(cancelled_runtime_tool_result(
            request,
            binding,
            ToolTransportKind::EdgeWs,
        ));
    }
    let Some(pool) = pool else {
        return EdgeTransportAttempt::Unavailable("socket_pool_unavailable");
    };
    let Some(dispatch) = dispatch else {
        // A socket-only result cannot be acknowledged durably and would replay
        // forever after reconnect. Direct delivery is therefore unavailable
        // unless the same invocation first has a durable dispatch row.
        return EdgeTransportAttempt::Unavailable("dispatch_store_unavailable");
    };
    // Workspace isolation: both same-user and cross-user lookups use the same
    // requesting workspace_id so that workspace-B requests cannot select an
    // edge that belongs to workspace-A even when both are owned by the same user.
    let requesting_workspace_id = request
        .workspace_record
        .as_ref()
        .map(|w| w.workspace_id.as_str());
    let selected_executor = plan.selected_executor_id();
    let managed_workspace = plan
        .runtime_process_authorization()
        .map(|context| context.managed_workspace_id.as_str());
    let provider_scope = plan
        .approved_bash_write()
        .and_then(|scope| match &scope.authority {
            astra_turn_types::ProtectedBashWriteAuthority::ProviderRegistration {
                provider,
                connection_user_id,
            } => Some((provider, connection_user_id)),
            _ => None,
        });
    let pinned;
    let cross_owner;
    let unpinned;
    let (candidates, edge_owner_user_id) = if let Some((provider, owner)) = provider_scope {
        let Some(agent_id) = selected_executor else {
            return EdgeTransportAttempt::Unavailable("executor_binding_missing");
        };
        let Some(edge) = pool.find_user_edge_by_agent_and_workspace(
            owner,
            agent_id,
            Some(&provider.provider_scope_id),
        ) else {
            return EdgeTransportAttempt::Unavailable("no_connected_edge");
        };
        if edge.provider_id.as_deref() != Some(provider.provider_id.as_str()) {
            return EdgeTransportAttempt::AdmissionRejected(
                "selected Runner provider changed after approval".into(),
            );
        }
        pinned = edge;
        (std::slice::from_ref(&pinned), owner.as_str())
    } else if let Some(workspace_id) = managed_workspace {
        let Some(agent_id) = selected_executor else {
            return EdgeTransportAttempt::Unavailable("executor_binding_missing");
        };
        let provider = astra_turn_types::ProviderRunOwner {
            provider_id: "moi".into(),
            provider_scope_id: workspace_id.into(),
        };
        let Some((owner, edge)) = pool.find_provider_edge(agent_id, &provider) else {
            return EdgeTransportAttempt::Unavailable("no_connected_edge");
        };
        pinned = edge;
        cross_owner = owner;
        (std::slice::from_ref(&pinned), cross_owner.as_str())
    } else if let Some(agent_id) = selected_executor {
        if let Some(edge) = pool.find_user_edge_by_agent_and_workspace(
            &request.user_id,
            agent_id,
            requesting_workspace_id,
        ) {
            pinned = edge;
            (std::slice::from_ref(&pinned), request.user_id.as_str())
        } else if requesting_workspace_id.is_some()
            && let Some((owner, edge)) =
                pool.find_edge_by_agent_id(agent_id, requesting_workspace_id)
        {
            pinned = edge;
            cross_owner = owner;
            (std::slice::from_ref(&pinned), cross_owner.as_str())
        } else {
            return EdgeTransportAttempt::Unavailable("no_connected_edge");
        }
    } else {
        unpinned = pool.get_user_edges(&request.user_id, requesting_workspace_id);
        (unpinned.as_slice(), request.user_id.as_str())
    };
    let edge = match select_capable_connected_edge(
        candidates,
        selected_executor,
        request,
        tool_registry,
    ) {
        Ok(Some(edge)) => edge,
        Ok(None) => return EdgeTransportAttempt::Unavailable("no_connected_edge"),
        Err(denial) => {
            return EdgeTransportAttempt::Delivered(capability_denied_result(
                request, &denial.0, denial.1,
            ));
        }
    };
    let connection_id = if check_registry_generation {
        let Some(connection_id) = edge.registry_edge_id.as_deref() else {
            return EdgeTransportAttempt::Unavailable("socket_registration_missing");
        };
        Some(connection_id)
    } else {
        None
    };
    if let Some(authorization) = plan.runtime_edge_dispatch_authorization() {
        if authorization.executor_id != edge.edge_agent_id {
            return EdgeTransportAttempt::AdmissionRejected(
                "selected edge does not match the provider authorization scope".to_string(),
            );
        }
    }
    if let Some(workspace_id) = managed_workspace
        && (!astra_server_types::edge_ws_protocol::runtime_process_authorization_applies_to_tool(
            &request.tool_name,
        ) || plan.runtime_edge_dispatch_authorization().is_none()
            || edge.provider_id.as_deref() != Some("moi")
            || edge.workspace_id.as_deref() != Some(workspace_id))
    {
        return EdgeTransportAttempt::AdmissionRejected(
            "managed Bash requires the authenticated MOI executor binding".into(),
        );
    }
    // Shared executors retain ordinary Bash with live IAM reauthorization.
    // Only the initiating user's registered executor can receive that user's key.
    let product_workspace = plan
        .runtime_process_authorization()
        .filter(|authorization| authorization.executor_belongs_to_actor(edge_owner_user_id))
        .map(|authorization| authorization.managed_workspace_id.as_str());
    if product_workspace.is_some()
        && !astra_server_types::edge_ws_protocol::supports_runtime_process_authorization(
            edge.capabilities.as_ref(),
        )
    {
        return EdgeTransportAttempt::AdmissionRejected(
            "selected edge does not support runtime process authorization".to_string(),
        );
    }
    if plan.approved_bash_write().is_some()
        && !astra_server_types::edge_ws_protocol::supports_protected_bash_write(
            edge.capabilities.as_ref(),
        )
    {
        return EdgeTransportAttempt::AdmissionRejected(
            "selected Runner cannot enforce protected-write approval".to_string(),
        );
    }
    let plan = match plan.bind_execution_ceiling(
        edge_owner_user_id,
        &edge.edge_agent_id,
        edge.workspace_dir.as_deref(),
        edge.workspace_id.as_deref(),
        edge.materialization_id.as_deref(),
    ) {
        Ok(plan) => plan,
        Err(reason) => return EdgeTransportAttempt::AdmissionRejected(reason),
    };
    let plan = &plan;
    let dispatch_identity = EdgeDispatchIdentity::new(
        edge_owner_user_id,
        &request.session_id,
        &request.run_id,
        &request.turn_chain_id,
        plan.dispatch_request_id(),
    );
    let payload = match plan.dispatch_payload() {
        Ok(payload) => payload,
        Err(error) => {
            return EdgeTransportAttempt::Delivered(astra_tools::ToolResult::error(format!(
                "dispatch payload serialization failed: {error}"
            )));
        }
    };
    let receipts = EdgeDispatchReceipts {
        request,
        binding,
        plan,
        identity: &dispatch_identity,
        edge_agent_id: &edge.edge_agent_id,
    };
    let cancelled_result = || {
        Box::pin(async {
            receipts
                .recover_interrupted(
                    dispatch.as_ref(),
                    ToolTransportKind::EdgeWs,
                    Instant::now() + EDGE_CANCELLATION_SETTLEMENT_BUDGET,
                )
                .await
                .unwrap_or_else(|| {
                    edge_cancellation_result(request, binding, ToolTransportKind::EdgeWs, false)
                })
        })
    };
    let admission = if let Some(connection_id) = connection_id {
        dispatch
            .admit_and_claim_socket_dispatch(
                &dispatch_identity,
                &edge.edge_agent_id,
                &payload,
                connection_id,
            )
            .await
    } else {
        dispatch
            .admit_and_claim_direct_dispatch(&dispatch_identity, &edge.edge_agent_id, &payload)
            .await
            .map(Some)
    };
    let process_context = match admission {
        Ok(Some(astra_services::multi_agent::EdgeDirectDispatchAdmission::Claimed)) => {
            let registration = product_workspace
                .map(|_| {
                    pool.managed_registration(edge_owner_user_id, edge)
                        .ok_or_else(|| {
                            "the selected executor's active registration is unavailable".to_owned()
                        })
                })
                .transpose();
            let authorization = match (registration, plan.runtime_edge_dispatch_authorization()) {
                (Ok(registration), Some(authorization)) => {
                    authorize_edge_dispatch(
                        authorization,
                        request,
                        registration.as_ref().zip(product_workspace),
                    )
                    .await
                }
                (Ok(_), None) => Ok(None),
                (Err(error), _) => Err(error),
            };
            match authorization {
                Ok(process_context) => process_context,
                Err(error) => {
                    let terminalized = dispatch
                        .fail_dispatch(
                            &dispatch_identity,
                            &edge.edge_agent_id,
                            "provider authorization denied before delivery",
                        )
                        .await;
                    if !matches!(&terminalized, Ok(true)) {
                        dispatch.record_unconfirmed_direct_settlement();
                    }
                    let outcome = match terminalized {
                        Ok(true) => EdgeTransportAttempt::AdmissionRejected(error),
                        Ok(false) => EdgeTransportAttempt::AdmissionOutcomeUnknown(
                            "provider authorization was denied but the durable claim was no longer fail-able"
                                .to_string(),
                        ),
                        Err(_) => EdgeTransportAttempt::AdmissionOutcomeUnknown(
                            "provider authorization was denied but the durable claim could not be closed"
                                .to_string(),
                        ),
                    };
                    return outcome;
                }
            }
        }
        Ok(Some(astra_services::multi_agent::EdgeDirectDispatchAdmission::Observing)) => {
            let wait = dispatch.wait_result(&dispatch_identity, plan.wait_timeout());
            let result = if let Some(token) = cancel_token.as_ref() {
                tokio::select! {
                    biased;
                    result = wait => result,
                    _ = token.cancelled() => {
                        // An observer must not cancel another owner's dispatch.
                        return EdgeTransportAttempt::Delivered(cancelled_result().await).into_replay();
                    }
                }
            } else {
                wait.await
            };
            return match result {
                Ok(Some(result_json)) => receipts.deliver(&result_json).into_replay(),
                Ok(None) => {
                    EdgeTransportAttempt::TransportDisconnected("terminal result not received")
                }
                Err(error) => {
                    tracing::warn!(%error, request_id = %plan.dispatch_request_id(), "Edge dispatch observation failed");
                    EdgeTransportAttempt::TransportDisconnected("durable result read failed")
                }
            };
        }
        Ok(Some(astra_services::multi_agent::EdgeDirectDispatchAdmission::Terminal(
            result_json,
        ))) => {
            return receipts.deliver(&result_json).into_replay();
        }
        Ok(None) => {
            tracing::debug!(
                target: "astra_runtime::edge_dispatch_diag",
                user_id = %edge_owner_user_id,
                edge_agent_id = %edge.edge_agent_id,
                ?connection_id,
                request_id = %dispatch_identity.request_id,
                "Edge direct admission skipped without a fresh current lease"
            );
            return EdgeTransportAttempt::Unavailable("stale_socket_registration");
        }
        Err(astra_services::multi_agent::EdgeDispatchAdmissionError::Rejected(error)) => {
            return EdgeTransportAttempt::AdmissionRejected(error);
        }
        Err(astra_services::multi_agent::EdgeDispatchAdmissionError::OutcomeUnknown(error)) => {
            return EdgeTransportAttempt::AdmissionOutcomeUnknown(error.to_string());
        }
    };
    tracing::info!(
        target: "astra_runtime::edge_dispatch_diag",
        tool = %request.tool_name,
        edge_agent_id = %edge.edge_agent_id,
        edge_owner_user_id = %edge_owner_user_id,
        invocation_user_id = %plan.identity().user_id,
        "edge_dispatch: durable direct delivery admitted; sending tool request over WS"
    );
    let carrier = astra_logging::trace_context::current();
    let result_identity = &dispatch_identity;
    let result_edge = edge.edge_agent_id.as_str();
    let recover_result = |deadline: tokio::time::Instant| async move {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        let body = match dispatch.wait_result(result_identity, Some(remaining)).await {
            Ok(body) => body?,
            Err(error) => {
                tracing::warn!(%error, request_id = %result_identity.request_id, "direct Edge result observation failed");
                return None;
            }
        };
        let result = super::tool_execution_service::canonical_edge_completion(
            result_identity,
            result_edge,
            &body,
        )
        .inspect_err(|error| {
            tracing::warn!(%error, request_id = %result_identity.request_id, "invalid durable direct Edge result");
        })
        .ok()?;
        Some(astra_server_types::edge_connection_pool::EdgeToolResult {
            is_error: astra_thin_client::tool_result_status_is_error(&result.status)
                .expect("canonical result has a known status"),
            output: result.output,
            duration_ms: Some(result.duration_ms),
            tool_result_fields: result.tool_result_fields,
        })
    };
    let edge_result = pool
        .execute_durably_admitted_invocation_with_result_recovery(
            astra_server_types::edge_connection_pool::DurablyAdmittedEdgeInvocation {
                provider_stage_dispatch: request.provider_stage_dispatch.as_ref(),
                expected_connection: Some(edge),
                execution_ceiling: plan.execution_ceiling(),
                approved_bash_write: plan.approved_bash_write(),
                connection_user_id: edge_owner_user_id,
                identity: plan.identity(),
                edge_agent_id: &edge.edge_agent_id,
                tool: &request.tool_name,
                args: &request.args,
                runtime_process_authorization: process_context.as_ref(),
                timeout_secs: plan.execution_timeout_secs(),
                execution_deadline_unix_ms: plan.execution_deadline_unix_ms(),
                execution_timeout_ms: plan.execution_timeout_ms(),
                command_timeout_cap_ms: plan.command_timeout_cap_ms(),
                cancel_token,
                traceparent: carrier.traceparent.as_deref(),
                tracestate: carrier.tracestate.as_deref(),
            },
            recover_result,
        )
        .await;
    tracing::info!(
        target: "astra_runtime::edge_dispatch_diag",
        tool = %request.tool_name,
        edge_agent_id = %edge.edge_agent_id,
        request_id = %plan.dispatch_request_id(),
        delivery_error = ?edge_result.as_ref().err(),
        "edge_dispatch: try_edge_websocket execute_tool_with_cancel returned"
    );
    let edge_result = match edge_result {
        Ok(result) => result,
        Err(
            error @ (EdgeInvocationDeliveryError::NotSent(_)
            | EdgeInvocationDeliveryError::CancelledBeforeEnqueue),
        ) => {
            let mut result = if let EdgeInvocationDeliveryError::NotSent(reason) = error {
                let mut result =
                    astra_tools::ToolResult::error(reason.to_owned()).with_execution_not_started();
                result
                    .metadata
                    .get_or_insert_default()
                    .insert("retryable".into(), Value::Bool(false));
                result
            } else {
                cancelled_runtime_tool_result(request, binding, ToolTransportKind::EdgeWs)
            };
            let receipt = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: dispatch_identity.session_id.clone(),
                    run_id: dispatch_identity.run_id.clone(),
                    turn_chain_id: dispatch_identity.turn_chain_id.clone(),
                    request_id: dispatch_identity.request_id.clone(),
                    edge_agent_id: edge.edge_agent_id.clone(),
                    status: "rejected".into(),
                    output: result.output.clone(),
                    duration_ms: 0,
                    tool_result_fields: result.metadata.clone(),
                },
            );
            let receipt = serde_json::to_string(&receipt)
                .expect("typed Edge result contains only serializable protocol fields");
            // Preserve proof of non-delivery even if receipt persistence is
            // uncertain. This owner never attempted socket delivery.
            let settlement = timeout_at(
                Instant::now() + EDGE_CANCELLATION_SETTLEMENT_BUDGET,
                dispatch.deliver_result(&dispatch_identity, &edge.edge_agent_id, &receipt),
            )
            .await;
            if !matches!(settlement, Ok(Ok(true))) {
                dispatch.record_unconfirmed_direct_settlement();
                result
                    .metadata
                    .get_or_insert_with(serde_json::Map::new)
                    .insert(
                        "dispatch_receipt_unconfirmed".into(),
                        serde_json::json!(true),
                    );
            }
            return EdgeTransportAttempt::Delivered(result);
        }
        Err(EdgeInvocationDeliveryError::CancelledAfterEnqueue) => {
            return EdgeTransportAttempt::Delivered(cancelled_result().await);
        }
        Err(EdgeInvocationDeliveryError::Unknown(reason)) => {
            return EdgeTransportAttempt::TransportDisconnected(reason);
        }
    };
    // A concurrently cancelled caller must not discard an already received
    // result: the executor's actual response is more informative.
    EdgeTransportAttempt::Delivered(plan.delivered_result_with_fields(
        edge_result.output,
        edge_result.is_error,
        ToolTransportKind::EdgeWs,
        edge_result.tool_result_fields,
        edge_result.duration_ms,
    ))
}

async fn authorize_edge_dispatch(
    authorization: &astra_services::runs::RuntimeEdgeDispatchAuthorizationContext,
    request: &ToolExecutionRequest,
    managed: Option<(&ManagedEdgeRegistration, &str)>,
) -> Result<Option<RuntimeProcessAuthorizationContext>, String> {
    let client = astra_core::net::client_builder_for_target(&authorization.endpoint_url)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(Duration::from_secs(if managed.is_some() { 20 } else { 10 }))
        .build()
        .map_err(|_| "runtime executor authorization client is unavailable".to_string())?;
    #[derive(serde::Serialize)]
    struct DispatchRequest<'a> {
        task_id: &'a str,
        executor_id: &'a str,
        run_id: &'a str,
        turn_chain_id: &'a str,
        tool_call_id: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        edge_registration: Option<&'a ManagedEdgeRegistration>,
    }
    let body = serde_json::to_vec(&DispatchRequest {
        task_id: &authorization.task_id,
        executor_id: &authorization.executor_id,
        run_id: &request.run_id,
        turn_chain_id: &request.turn_chain_id,
        tool_call_id: &request.tool_call_id,
        edge_registration: managed.map(|(registration, _)| registration),
    })
    .map_err(|_| "runtime executor authorization request could not be encoded".to_string())?;
    let mut bearer = reqwest::header::HeaderValue::from_str(&authorization.authorization)
        .map_err(|_| "runtime executor authorization grant is invalid".to_string())?;
    bearer.set_sensitive(true);
    let mut builder = client
        .post(&authorization.endpoint_url)
        .header(reqwest::header::AUTHORIZATION, bearer)
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if managed.is_some() {
        let key = super::edge::edge_service_status_handler::backend_service_key()
            .ok_or("managed Bash service authentication is unavailable")?;
        let grant = authorization
            .authorization
            .strip_prefix("Bearer ")
            .ok_or("managed Bash grant is invalid")?;
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(key.as_bytes())
            .map_err(|_| "managed Bash service authentication is unavailable".to_string())?;
        mac.update(b"moi-managed-bash-dispatch-v1\n");
        mac.update(grant.as_bytes());
        mac.update(b"\n");
        mac.update(&body);
        let signature =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        let mut signature = reqwest::header::HeaderValue::from_str(&signature)
            .map_err(|_| "managed Bash service authentication is unavailable".to_string())?;
        signature.set_sensitive(true);
        builder = builder.header("X-Astra-Managed-Bash-Signature", signature);
    }
    let response = builder
        .body(body)
        .send()
        .await
        .map_err(|_| "runtime executor authorization service is unavailable".to_string())?;
    match (response.status(), managed) {
        (reqwest::StatusCode::OK, Some((_, managed_workspace))) => {
            #[derive(serde::Deserialize)]
            struct ProductCredential {
                api_key: String,
                endpoint: Option<String>,
                workspace_id: Option<String>,
            }
            let credential = response
                .json::<ProductCredential>()
                .await
                .map_err(|_| "managed Bash Product credential is unavailable".to_string())?;
            if !RuntimeProcessAuthorizationContext::valid_product_api_key(&credential.api_key) {
                return Err("managed Bash Product credential is invalid".to_string());
            }
            let product_connection = match (credential.endpoint, credential.workspace_id) {
                (Some(endpoint), Some(workspace_id))
                    if workspace_id == managed_workspace
                        && reqwest::Url::parse(&endpoint).is_ok_and(|url| {
                            matches!(url.scheme(), "http" | "https")
                                && url.host_str().is_some()
                                && url.username().is_empty()
                                && url.password().is_none()
                                && url.query().is_none()
                                && url.fragment().is_none()
                        }) =>
                {
                    Some(RuntimeProductConnection {
                        endpoint,
                        workspace_id,
                    })
                }
                (None, None) if authorization.executor_id.starts_with("sbx-") => None,
                _ => return Err("managed Bash Product connection is invalid".into()),
            };
            Ok(Some(RuntimeProcessAuthorizationContext {
                product_api_key: credential.api_key,
                product_connection,
            }))
        }
        (status, None) if status.is_success() => Ok(None),
        (reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN, _) => {
            Err("current runtime executor authorization was denied".to_string())
        }
        _ => Err("runtime executor authorization service did not confirm dispatch".to_string()),
    }
}

async fn try_edge_dispatch(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    plan: &EdgeBoundExecutionPlan,
    dispatch: Option<Arc<dyn astra_services::multi_agent::EdgeDispatchService>>,
    registry: Option<&Arc<dyn astra_services::multi_agent::EdgeRegistryService>>,
    tool_registry: &astra_runtime_env::ToolRegistry,
    cancel_token: Option<Arc<CancellationToken>>,
) -> EdgeTransportAttempt {
    let (Some(dispatch), Some(registry)) = (dispatch, registry) else {
        return EdgeTransportAttempt::Unavailable("durable_relay_unconfigured");
    };
    if cancel_token
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return EdgeTransportAttempt::Delivered(cancelled_runtime_tool_result(
            request,
            binding,
            ToolTransportKind::EdgeLedger,
        ));
    }
    // Cross-user dispatch: if the plan names a specific executor (sandbox edge),
    // look it up directly by agent_id so we find a service-account-owned edge
    // even when the tool request comes from a different (real) user.
    // Workspace filtering prevents cross-workspace agent hijacking.
    // Fallback to list_by_user when no executor is pinned (same-user dispatch).
    let requesting_workspace_id = request
        .workspace_record
        .as_ref()
        .map(|w| w.workspace_id.as_str());
    let agent = if let Some(executor_id) = plan.selected_executor_id() {
        let find_agent = async {
            if let Some(workspace_id) = requesting_workspace_id {
                registry
                    .find_by_agent_id_and_workspace(executor_id, Some(workspace_id))
                    .await
            } else {
                // Without an authorization scope, a pinned executor may only be
                // resolved within the requesting user. Never scan other users by
                // an unowned, self-reported edge_agent_id.
                registry
                    .find_by_user_and_agent(&request.user_id, executor_id)
                    .await
            }
        };
        let agent_result = if let Some(token) = cancel_token.as_ref() {
            tokio::select! {
                _ = token.cancelled() => {
                    return EdgeTransportAttempt::Delivered(cancelled_runtime_tool_result(
                        request,
                        binding,
                        ToolTransportKind::EdgeLedger
                    ));
                }
                result = find_agent => result,
            }
        } else {
            find_agent.await
        };
        match agent_result {
            Ok(Some(agent)) => {
                match select_capable_edge_agent(
                    std::slice::from_ref(&agent),
                    None,
                    request,
                    tool_registry,
                ) {
                    Ok(Some(_)) => agent,
                    Ok(None) => return EdgeTransportAttempt::Unavailable("no_fresh_edge_lease"),
                    Err(ref err) => {
                        return EdgeTransportAttempt::Delivered(capability_denied_result(
                            request,
                            &err.0,
                            err.1.clone(),
                        ));
                    }
                }
            }
            Ok(None) => return EdgeTransportAttempt::Unavailable("no_fresh_edge_lease"),
            Err(error) => return edge_registry_lookup_failed(request, plan, &error),
        }
    } else {
        let list_agents = registry.list_by_user(&request.user_id);
        let agents_result = if let Some(token) = cancel_token.as_ref() {
            tokio::select! {
                _ = token.cancelled() => {
                    return EdgeTransportAttempt::Delivered(cancelled_runtime_tool_result(
                        request,
                        binding,
                        ToolTransportKind::EdgeLedger
                    ));
                }
                result = list_agents => result,
            }
        } else {
            list_agents.await
        };
        let agents = match agents_result {
            Ok(agents) => agents,
            Err(error) => return edge_registry_lookup_failed(request, plan, &error),
        };
        match select_capable_edge_agent(&agents, None, request, tool_registry) {
            Ok(Some(agent)) => agent.clone(),
            Ok(None) => return EdgeTransportAttempt::Unavailable("no_fresh_edge_lease"),
            Err(ref err) => {
                return EdgeTransportAttempt::Delivered(capability_denied_result(
                    request,
                    &err.0,
                    err.1.clone(),
                ));
            }
        }
    };
    if cancel_token
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return EdgeTransportAttempt::Delivered(cancelled_runtime_tool_result(
            request,
            binding,
            ToolTransportKind::EdgeLedger,
        ));
    }
    if plan.approved_bash_write().is_some()
        && !astra_server_types::edge_ws_protocol::supports_protected_bash_write(
            agent.capabilities.as_ref(),
        )
    {
        return EdgeTransportAttempt::AdmissionRejected(
            "selected Runner cannot enforce protected-write approval".to_string(),
        );
    }
    let plan = match plan.bind_execution_ceiling(
        &agent.user_id,
        &agent.edge_agent_id,
        agent.worktree_path.as_deref(),
        agent.workspace_id.as_deref(),
        agent.materialization_id.as_deref(),
    ) {
        Ok(plan) => plan,
        Err(reason) => return EdgeTransportAttempt::AdmissionRejected(reason),
    };
    let plan = &plan;
    let request_id = plan.dispatch_request_id().to_string();
    // Use the edge owner's user_id (from the registry record) for the dispatch
    // identity, not the request user_id. The edge relay polls its own user_id,
    // so sandbox service-account edges would never see rows keyed to the real
    // user. request.user_id is preserved in session/run/turn fields for tracing.
    let identity = EdgeDispatchIdentity::new(
        &agent.user_id,
        &request.session_id,
        &request.run_id,
        &request.turn_chain_id,
        &request_id,
    );
    if !identity.is_complete() {
        return EdgeTransportAttempt::Delivered(astra_tools::ToolResult::error(
            "edge dispatch identity is incomplete; run_id and turn_chain_id are required"
                .to_string(),
        ));
    }
    let payload = match plan.dispatch_payload() {
        Ok(payload) => payload,
        Err(error) => {
            return EdgeTransportAttempt::Delivered(astra_tools::ToolResult::error(format!(
                "dispatch payload serialization failed: {error}"
            )));
        }
    };
    let receipts = EdgeDispatchReceipts {
        request,
        binding,
        plan,
        identity: &identity,
        edge_agent_id: &agent.edge_agent_id,
    };
    match dispatch
        .admit_dispatch_with_wake_target(
            &identity,
            &agent.edge_agent_id,
            &payload,
            registry
                .has_durable_routing()
                .then_some(agent.edge_id.as_str()),
        )
        .await
    {
        Ok(astra_services::multi_agent::EdgeDispatchAdmission::Pending) => {}
        Ok(astra_services::multi_agent::EdgeDispatchAdmission::Terminal(result_json)) => {
            return receipts.deliver(&result_json).into_replay();
        }
        Err(astra_services::multi_agent::EdgeDispatchAdmissionError::Rejected(error)) => {
            return EdgeTransportAttempt::AdmissionRejected(error);
        }
        Err(astra_services::multi_agent::EdgeDispatchAdmissionError::OutcomeUnknown(error)) => {
            return EdgeTransportAttempt::AdmissionOutcomeUnknown(error.to_string());
        }
    }
    let wait_result = dispatch.wait_result(&identity, plan.wait_timeout());
    let result_json = if let Some(token) = cancel_token.as_ref() {
        tokio::select! {
            biased;
            result = wait_result => result,
            _ = token.cancelled() => {
                let deadline = Instant::now() + EDGE_CANCELLATION_SETTLEMENT_BUDGET;
                let cancelled_before_claim = match timeout_at(
                    deadline,
                    dispatch.fail_dispatch(&identity, &agent.edge_agent_id, EDGE_DISPATCH_CANCELLED_REASON),
                ).await
                {
                    Ok(Ok(updated)) => updated,
                    Ok(Err(error)) => {
                        tracing::warn!(%error, %request_id, "failed to mark dispatch as cancelled");
                        false
                    }
                    Err(_) => {
                        tracing::warn!(%request_id, "timed out marking dispatch as cancelled");
                        false
                    }
                };
                if !cancelled_before_claim
                    && let Some(result) = receipts.recover_interrupted(
                        dispatch.as_ref(), ToolTransportKind::EdgeLedger, deadline,
                    ).await
                {
                    return EdgeTransportAttempt::Delivered(result);
                }
                return EdgeTransportAttempt::Delivered(edge_cancellation_result(
                    request, binding, ToolTransportKind::EdgeLedger, cancelled_before_claim,
                ));
            }
        }
    } else {
        wait_result.await
    };
    let result_json = match result_json {
        Ok(result) => result,
        Err(error) => {
            // An observation failure is not proof that the execution expired.
            // Preserve its durable result for replay or a later observer.
            tracing::warn!(%error, request_id = %request_id, "edge dispatch result observation failed");
            return EdgeTransportAttempt::TransportDisconnected("durable result read failed");
        }
    };
    let Some(result_json) = result_json else {
        use astra_services::multi_agent::edge_dispatch::{
            EdgeDispatchTerminal, TimeoutReconciliation,
        };
        // Once a relay timeout is observed, give its pending-only expiration
        // a bounded chance to settle even if cancellation arrives concurrently.
        // Otherwise a cancelled but still-pending row could be claimed later.
        let reconciliation = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            dispatch.reconcile_timeout(&identity, &agent.edge_agent_id),
        )
        .await;
        match reconciliation {
            Ok(Ok(TimeoutReconciliation::ExpiredBeforeClaim)) => {
                return EdgeTransportAttempt::Delivered(unclaimed_relay_result(
                    request,
                    binding,
                    EdgeDispatchServerReceiptKind::ExpiredBeforeClaim,
                ));
            }
            Ok(Ok(TimeoutReconciliation::Terminal(EdgeDispatchTerminal::ServerReceipt(
                receipt,
            )))) => {
                return EdgeTransportAttempt::Delivered(unclaimed_relay_result(
                    request,
                    binding,
                    receipt.kind,
                ));
            }
            Ok(Ok(TimeoutReconciliation::Terminal(
                EdgeDispatchTerminal::UnvalidatedToolResult(body),
            ))) => {
                if let Ok(result) = receipts.decode(body.json(), ToolTransportKind::EdgeLedger) {
                    return EdgeTransportAttempt::Delivered(result);
                }
            }
            Ok(Err(error)) => {
                tracing::warn!(%error, request_id = %request_id, "failed to reconcile dispatch timeout")
            }
            Err(_) => {
                tracing::warn!(request_id = %request_id, "timed out reconciling dispatch timeout")
            }
            _ => {}
        }
        if cancel_token
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return EdgeTransportAttempt::Delivered(edge_cancellation_result(
                request,
                binding,
                ToolTransportKind::EdgeLedger,
                false,
            ));
        }
        return EdgeTransportAttempt::TransportDisconnected(
            "terminal result unconfirmed at the dispatch deadline",
        );
    };
    receipts.deliver(&result_json)
}

fn edge_registry_lookup_failed(
    request: &ToolExecutionRequest,
    plan: &EdgeBoundExecutionPlan,
    error: &str,
) -> EdgeTransportAttempt {
    tracing::warn!(
        target: "astra_runtime::edge_dispatch_diag",
        run_id = %request.run_id,
        request_id = %plan.dispatch_request_id(),
        executor_id = ?plan.selected_executor_id(),
        reason = "registry_lookup_failed",
        %error,
        "Edge route lookup failed before dispatch"
    );
    EdgeTransportAttempt::Unavailable("registry_lookup_failed")
}

fn unclaimed_relay_result(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    kind: EdgeDispatchServerReceiptKind,
) -> astra_tools::ToolResult {
    match kind {
        EdgeDispatchServerReceiptKind::Cancelled => {
            return edge_cancellation_result(request, binding, ToolTransportKind::EdgeLedger, true);
        }
        EdgeDispatchServerReceiptKind::ExpiredBeforeClaim => {}
    }
    let side_effects_maybe = request.may_have_side_effects();
    let detail = unconfirmed_execution_detail(side_effects_maybe);
    let message = format!(
        "Tool '{}' timed out before this Edge relay request was claimed. Execution through another delivery path has not been ruled out. {detail}",
        request.tool_name
    );
    let mut metadata = super::tool_transport_metadata::delivered_binding_event_fields(
        &request.workspace,
        &request.executor,
        ToolTransportKind::EdgeLedger,
    );
    attach_runtime_policy_metadata(&mut metadata, binding);
    let mut error = astra_runtime_env::RuntimeError::new(
        astra_runtime_env::RuntimeErrorKind::ToolTimeout,
        &message,
    )
    .with_next_action(astra_runtime_env::RuntimeRecoveryAction::InspectEffectsBeforeRetry);
    error.retryable = false;
    attach_runtime_error_metadata(&mut metadata, &error, TOOL_ERROR_KIND_TOOL_TIMEOUT);
    metadata.insert("dispatch_fact".into(), "expired_before_claim".into());
    let mut result = astra_tools::ToolResult {
        output: message,
        metadata: Some(metadata),
        is_error: true,
        exit_semantics: None,
    }
    .with_execution_outcome_unknown();
    set_edge_effect_risk(result.metadata.get_or_insert_default(), side_effects_maybe);
    result
}

fn unconfirmed_execution_detail(side_effects_maybe: bool) -> &'static str {
    if side_effects_maybe {
        "The tool may have changed state. Inspect the outcome before retrying."
    } else {
        "The tool is read-only and may still be running."
    }
}

fn edge_cancellation_result(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    transport: ToolTransportKind,
    cancelled_before_claim: bool,
) -> astra_tools::ToolResult {
    let side_effects_maybe = request.may_have_side_effects();
    let detail = unconfirmed_execution_detail(side_effects_maybe);
    let message = if cancelled_before_claim {
        format!(
            "Tool '{}' was cancelled before this Edge relay request was claimed. Execution through another delivery path has not been ruled out. {detail}",
            request.tool_name
        )
    } else {
        format!(
            "Cancellation was requested for tool '{}', but whether it started is unknown. {detail}",
            request.tool_name
        )
    };
    let mut result =
        astra_tools::cancelled_tool_result_without_receipt(message, side_effects_maybe);
    attach_runtime_result_binding(
        &mut result,
        &request.workspace,
        &request.executor,
        binding,
        transport,
    );
    if cancelled_before_claim {
        result
            .metadata
            .get_or_insert_default()
            .insert("dispatch_fact".into(), "cancelled_before_claim".into());
    }
    result
}

impl EdgeTransportAttempt {
    fn into_replay(mut self) -> Self {
        if let Self::Delivered(result) = &mut self {
            super::tool_transport_metadata::mark_receipt_reused(result);
        }
        self
    }
}

/// All durable reads for this invocation share the same receipt validation.
struct EdgeDispatchReceipts<'a> {
    request: &'a ToolExecutionRequest,
    binding: &'a astra_runtime_env::RunBinding,
    plan: &'a EdgeBoundExecutionPlan,
    identity: &'a EdgeDispatchIdentity,
    edge_agent_id: &'a str,
}

impl EdgeDispatchReceipts<'_> {
    fn decode(
        &self,
        body: &str,
        transport: ToolTransportKind,
    ) -> Result<astra_tools::ToolResult, &'static str> {
        if let Some(receipt) =
            EdgeDispatchServerReceipt::parse_matching(body, self.identity, self.edge_agent_id)
        {
            return Ok(unclaimed_relay_result(
                self.request,
                self.binding,
                receipt.kind,
            ));
        }
        let result = super::tool_execution_service::canonical_edge_completion(
            self.identity,
            self.edge_agent_id,
            body,
        )
        .map_err(|_| "retained outcome body failed validation")?;
        let is_error = astra_thin_client::tool_result_status_is_error(&result.status)
            .expect("canonical result has a known status");
        Ok(self.plan.delivered_result_with_fields(
            result.output,
            is_error,
            transport,
            result.tool_result_fields,
            Some(result.duration_ms),
        ))
    }

    fn deliver(&self, body: &str) -> EdgeTransportAttempt {
        match self.decode(body, ToolTransportKind::EdgeLedger) {
            Ok(result) => EdgeTransportAttempt::Delivered(result),
            Err(reason) => EdgeTransportAttempt::TransportDisconnected(reason),
        }
    }

    async fn recover_interrupted(
        &self,
        dispatch: &dyn EdgeDispatchService,
        transport: ToolTransportKind,
        deadline: Instant,
    ) -> Option<astra_tools::ToolResult> {
        if Instant::now() >= deadline {
            return None;
        }
        let _permit = EDGE_EXACT_RESULT_READS.try_acquire().ok()?;
        let body = timeout_at(
            deadline,
            dispatch.wait_result(self.identity, Some(Duration::ZERO)),
        )
        .await
        .ok()?
        .ok()??;
        self.decode(&body, transport).ok()
    }
}

fn edge_unavailable_result(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
) -> astra_tools::ToolResult {
    let mut offline_executor = request.executor.clone();
    offline_executor.status = ExecutorStatus::Offline;
    let mut metadata = binding_event_fields(&request.workspace, &offline_executor);
    attach_runtime_policy_metadata(&mut metadata, binding);
    attach_runtime_error_metadata(
        &mut metadata,
        &astra_runtime_env::RuntimeError::executor_offline(edge_unavailable_message(request)),
        RUN_BLOCKED_REASON_EXECUTOR_OFFLINE,
    );
    attach_route_unavailable_metadata(
        &mut metadata,
        request,
        "edge",
        "executor offline or unreachable",
    );
    astra_tools::ToolResult {
        output: edge_unavailable_message(request),
        metadata: Some(metadata),
        is_error: true,
        exit_semantics: None,
    }
}

fn edge_transport_failure_message(
    request: &ToolExecutionRequest,
    outcome_detail: Option<&str>,
) -> String {
    let transport = serde_json::to_value(request.executor.transport)
        .ok()
        .and_then(|value| value.as_str().map(ToString::to_string))
        .unwrap_or_else(|| "edge transport".to_string());
    if let Some(detail) = outcome_detail {
        format!(
            "Error: transport '{transport}' disconnected or could not confirm the durable outcome for tool '{}' on executor '{}' ({detail}). The request may have reached the edge; reconcile its durable invocation before any retry.",
            request.tool_name, request.executor.display_name
        )
    } else {
        format!(
            "Error: transport '{transport}' is unavailable before tool '{}' was dispatched to executor '{}'. This is an executor-route failure shared by tools on the same binding; changing the tool name does not change the route. Reconnect or select a different bound executor/provider, or continue with explicitly degraded coverage.",
            request.tool_name, request.executor.display_name
        )
    }
}

pub(crate) fn edge_admission_rejected_result(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    transport: &str,
    reason: &str,
) -> astra_tools::ToolResult {
    let message = format!(
        "Error: durable edge admission rejected tool '{}' for executor '{}': {reason}. The tool was not dispatched; correct the invocation identity, edge owner, or payload before retrying.",
        request.tool_name, request.executor.display_name
    );
    let mut degraded_executor = request.executor.clone();
    degraded_executor.status = ExecutorStatus::Degraded;
    let mut metadata = binding_event_fields(&request.workspace, &degraded_executor);
    attach_runtime_policy_metadata(&mut metadata, binding);
    attach_runtime_error_metadata(
        &mut metadata,
        &astra_runtime_env::RuntimeError::route_mismatch(&message),
        TOOL_ERROR_KIND_ROUTE_MISMATCH,
    );
    metadata.insert(
        "diagnostics".to_string(),
        Value::Array(vec![Value::String(format!(
            "{transport}: admission rejected: {reason}"
        ))]),
    );
    astra_tools::ToolResult {
        output: message,
        metadata: Some(metadata),
        is_error: true,
        exit_semantics: None,
    }
}

fn set_edge_effect_risk(metadata: &mut Map<String, Value>, side_effects_maybe: bool) {
    metadata.insert("side_effects_maybe".into(), Value::Bool(side_effects_maybe));
    if !side_effects_maybe {
        metadata.remove("next_action");
    }
}

fn edge_transport_failure_result(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    diagnostics: Vec<String>,
    outcome_detail: Option<&str>,
) -> astra_tools::ToolResult {
    let mut degraded_executor = request.executor.clone();
    degraded_executor.status = ExecutorStatus::Degraded;
    let mut metadata = binding_event_fields(&request.workspace, &degraded_executor);
    attach_runtime_policy_metadata(&mut metadata, binding);
    let outcome_may_be_unknown = outcome_detail.is_some();
    let message = edge_transport_failure_message(request, outcome_detail);
    let error = if outcome_may_be_unknown {
        astra_runtime_env::RuntimeError::transport_disconnected(&message)
    } else {
        astra_runtime_env::RuntimeError::transport_unavailable(&message)
    };
    attach_runtime_error_metadata(
        &mut metadata,
        &error,
        if outcome_may_be_unknown {
            RUN_BLOCKED_REASON_TRANSPORT_DISCONNECTED
        } else {
            RUN_BLOCKED_REASON_TRANSPORT_UNAVAILABLE
        },
    );
    let diagnostic = diagnostics
        .first()
        .map(String::as_str)
        .unwrap_or("transport unavailable before dispatch");
    tracing::info!(
        target: "astra_runtime::edge_dispatch_diag",
        session_id = %request.session_id,
        run_id = %request.run_id,
        tool_call_id = %request.tool_call_id,
        executor_id = %request.executor.executor_id,
        error_kind = %error.kind,
        outcome_certainty = if outcome_may_be_unknown { "unknown" } else { "not_dispatched" },
        // Unknown admission diagnostics may carry raw storage errors.
        diagnostic = if outcome_may_be_unknown { "" } else { diagnostic },
        "Edge tool route failed"
    );
    if outcome_may_be_unknown {
        // A lost route does not prove that execution started.
        metadata.remove("execution_started");
        metadata.remove("runtime_error");
        astra_tools::execution_outcome::insert_unknown_execution_fact(&mut metadata);
        set_edge_effect_risk(&mut metadata, request.may_have_side_effects());
        metadata.insert(
            "outcome_certainty".to_string(),
            Value::String("unknown".to_string()),
        );
    } else {
        attach_route_unavailable_metadata(&mut metadata, request, "edge", diagnostic);
    }
    if !diagnostics.is_empty() {
        metadata.insert(
            "diagnostics".to_string(),
            Value::Array(diagnostics.into_iter().map(Value::String).collect()),
        );
    }
    astra_tools::ToolResult {
        output: message,
        metadata: Some(metadata),
        is_error: true,
        exit_semantics: None,
    }
}
