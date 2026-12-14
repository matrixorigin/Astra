use std::sync::atomic::Ordering;

use astra_services::{OwnerScope, SessionArtifactStore};
use astra_turn_core::tool::schema::tool_schema_name;
use async_trait::async_trait;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use astra_tools::ToolExecutor;
use astra_tools::executor::SERVER_DIRECT_DEFAULT_EXECUTOR_TOOL_NAMES;
use astra_tools::tool_engine::{
    DynamicToolHandler, NotifyToolHandler, ToolEngine, ToolHandler, ToolInvocationMetadata,
};

use super::{RuntimeToolExecutor, memory_producer_id};
use crate::server::tool_agent_info::{AgentInfoIdentity, render_agent_info};
use crate::server::tool_agent_runtime::execute_agent_fanout_tool;
use crate::server::tool_database_snapshots::{execute_mo_query, rollback_database_snapshots};
use crate::server::tool_execution_result::tool_result_from_output;
use crate::server::tool_file_runtime::{
    execute_publish_artifact, execute_rollback_file_edits, execute_server_delete_file,
    execute_server_multi_edit, execute_server_run_script, execute_server_str_replace,
    execute_server_write_file,
};
use crate::server::tool_introspect::{current_introspect_snapshot, render_introspect_snapshot};
use crate::server::tool_local_execution::memory_args_with_context;
use crate::server::tool_plan_gate::{execute_enter_plan_mode, execute_exit_plan_mode};
use crate::server::tool_session_state_rollback::{
    self, RollbackSessionStateContext, SessionStateRestoreContext,
};
use crate::server::tool_work_lifecycle::{
    execute_run_next_work_item, execute_settle_work_item, execute_start_work,
};

/// Register a tool handler and log an error on failure (duplicate name).
///
/// Eliminates ~200 lines of repetitive `if let Err(error)` + `tracing::error!`
/// boilerplate in [`runtime_tool_engine`].
macro_rules! register_handler_or_log {
    ($engine:expr, $name:expr, $handler:expr) => {
        if let Err(error) = $engine.register_handler($name, $handler) {
            tracing::error!(
                target: "astra_runtime::tool_engine",
                tool = $name,
                error = %error,
                "failed to register built-in server tool handler"
            );
        }
    };
}

pub(super) fn runtime_tool_engine() -> ToolEngine<RuntimeToolExecutor> {
    let mut engine = ToolEngine::new();

    register_handler_or_log!(engine, "notify", NotifyToolHandler);
    register_handler_or_log!(
        engine,
        "web_search",
        DefaultExecutorToolHandler { name: "web_search" }
    );

    for name in SERVER_DIRECT_DEFAULT_EXECUTOR_TOOL_NAMES {
        register_handler_or_log!(engine, *name, DefaultExecutorToolHandler { name });
    }

    register_handler_or_log!(engine, "write_file", WriteFileToolHandler);
    register_handler_or_log!(engine, "str_replace", StrReplaceToolHandler);
    register_handler_or_log!(engine, "rollback_file_edits", RollbackFileEditsToolHandler);
    register_handler_or_log!(engine, "bash", BashToolHandler);
    register_handler_or_log!(engine, "get_agent_info", GetAgentInfoToolHandler);
    register_handler_or_log!(engine, "tool_search", ToolSearchToolHandler);
    register_handler_or_log!(engine, "memory", MemoryToolHandler);
    register_handler_or_log!(engine, "session", SessionToolHandler);
    register_handler_or_log!(engine, "start_work", StartWorkToolHandler);
    register_handler_or_log!(engine, "run_next_work_item", RunNextWorkItemToolHandler);
    register_handler_or_log!(engine, "settle_work_item", SettleWorkItemToolHandler);
    register_handler_or_log!(engine, "inspect_work_plan", InspectWorkPlanToolHandler);
    register_handler_or_log!(engine, "propose_work_plan", ProposeWorkPlanToolHandler);
    register_handler_or_log!(engine, "agent_fanout", AgentFanoutToolHandler);
    register_handler_or_log!(engine, "ask_user", AskUserToolHandler);
    register_handler_or_log!(engine, "enter_plan_mode", EnterPlanModeToolHandler);
    register_handler_or_log!(engine, "exit_plan_mode", ExitPlanModeToolHandler);
    register_handler_or_log!(engine, "introspect", IntrospectToolHandler);
    register_handler_or_log!(engine, "model_catalog", ModelCatalogToolHandler);
    register_handler_or_log!(engine, "reflect", ReflectToolHandler);
    register_handler_or_log!(engine, "compress_context", CompressContextToolHandler);
    register_handler_or_log!(
        engine,
        "rollback_session_state",
        RollbackSessionStateToolHandler
    );
    register_handler_or_log!(engine, "mo_query", MoQueryToolHandler);
    register_handler_or_log!(
        engine,
        "rollback_database_snapshots",
        RollbackDatabaseSnapshotsToolHandler
    );
    register_handler_or_log!(engine, "publish_artifact", PublishArtifactToolHandler);
    register_handler_or_log!(engine, "run_script", RunScriptToolHandler);

    if let Err(error) = engine.register_prefix_handler_with_validator(
        "mcp__",
        astra_core::tool_offer::is_mcp_namespaced_tool_name,
        McpToolHandler,
    ) {
        tracing::error!(
            target: "astra_runtime::tool_engine",
            error = %error,
            "failed to register dynamic server tool handler"
        );
    }

    engine
}

#[derive(Debug, Clone, Copy, Default)]
struct StartWorkToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for StartWorkToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_invocation(
            context,
            args,
            ToolInvocationMetadata::default(),
            cancel_token,
        )
        .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return astra_tools::cancelled_tool_result("start_work", false);
        }
        execute_start_work(context, args, invocation).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct RunNextWorkItemToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for RunNextWorkItemToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_invocation(
            context,
            args,
            ToolInvocationMetadata::default(),
            cancel_token,
        )
        .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return astra_tools::cancelled_tool_result("run_next_work_item", false);
        }
        execute_run_next_work_item(context, args, invocation).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct SettleWorkItemToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for SettleWorkItemToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_invocation(
            context,
            args,
            ToolInvocationMetadata::default(),
            cancel_token,
        )
        .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return astra_tools::cancelled_tool_result("settle_work_item", false);
        }
        execute_settle_work_item(context, args, invocation).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct GetAgentInfoToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for GetAgentInfoToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        _cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        let schemas = context.capability_filtered_server_tool_schemas();
        let tool_names: Vec<&str> = schemas.iter().filter_map(tool_schema_name).collect();
        tool_result_from_output(render_agent_info(
            args,
            AgentInfoIdentity {
                name: "astra",
                version: env!("CARGO_PKG_VERSION"),
                runtime: "cloud-server",
                user_id: &context.user_id,
                session_id: &context.session_id,
                workspace: context.workspace_root.display().to_string(),
            },
            &tool_names,
        ))
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ToolSearchToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for ToolSearchToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        _cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        let pool = context.current_tool_search_pool_schemas();
        let result = astra_tools::tool_search::tool_search_result(&pool, args);
        if let Some(query) = args.get("query").and_then(Value::as_str) {
            let selected = serde_json::from_str::<Value>(&result.output).ok();
            let selected_digests = selected
                .as_ref()
                .and_then(|value| value.get("matches"))
                .and_then(Value::as_array)
                .map(|matches| {
                    matches
                        .iter()
                        .filter_map(|entry| {
                            Some((
                                entry.get("name")?.as_str()?.to_string(),
                                entry.get("schema_digest")?.as_str()?.to_string(),
                            ))
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            tracing::debug!(
                target: "astra::deferred_tools",
                query,
                pool_size = pool.len(),
                selected_digests = ?selected_digests,
                "deferred discovery contract selected"
            );
        }
        result
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct MemoryToolHandler;

impl MemoryToolHandler {
    async fn execute_for_producer(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        producer_id: Option<&str>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("memory", false);
        }
        let action = match astra_tools::memory_tool_contract::memory_action_from_args(args) {
            Ok(action) => action,
            Err(error) => {
                return astra_tools::ToolResult::error(format!("Error: {error}"));
            }
        };
        let turn = context.journal_turn_index.load(Ordering::Relaxed);
        let isolated_args = memory_args_with_context(
            args,
            &context.session_id,
            &context.user_id,
            turn,
            memory_producer_id(producer_id),
        );
        let output = context
            .memoria_client
            .call(action.as_str(), &isolated_args)
            .await;
        if astra_tools::memoria::memoria_output_is_error(&output) {
            astra_tools::ToolResult::error(output)
        } else {
            astra_tools::ToolResult::text(output)
        }
    }
}

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for MemoryToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_for_producer(context, args, None, cancel_token)
            .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_for_producer(context, args, invocation.run_id, cancel_token)
            .await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct SessionToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for SessionToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("session", false);
        }
        crate::server::tool_session_runtime::execute_with_executor(context, args).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct InspectWorkPlanToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for InspectWorkPlanToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        crate::server::tool_work_plan::inspect(context, args, cancel_token).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ProposeWorkPlanToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for ProposeWorkPlanToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_invocation(
            context,
            args,
            ToolInvocationMetadata::default(),
            cancel_token,
        )
        .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        crate::server::tool_work_plan::propose(context, args, invocation, cancel_token).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct AgentFanoutToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for AgentFanoutToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_invocation(
            context,
            args,
            ToolInvocationMetadata::default(),
            cancel_token,
        )
        .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("agent_fanout", false);
        }
        execute_agent_fanout_tool(
            context.agent_tool_context_snapshot().as_ref(),
            args,
            invocation.tool_call_id,
            invocation.delegation_model_admission,
        )
        .await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct AskUserToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for AskUserToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: 重型 handler 入口处合作式取消检查
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("ask_user", false);
        }
        context.server_ask_user(args).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct EnterPlanModeToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for EnterPlanModeToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("enter_plan_mode", false);
        }
        execute_enter_plan_mode(
            context.plan_repo.as_ref(),
            &context.session_id,
            &context.user_id,
            &context.plan_mode_cache,
            context.plan_resume_hint_handle.as_ref(),
            context.plan_authoring_active_handle.as_ref(),
            args,
            cancel_token,
        )
        .await
    }
}

fn plan_review_request_id(session_id: &str, invocation_id: Option<&str>) -> String {
    use sha2::{Digest, Sha256};
    match invocation_id {
        Some(id) => {
            let identity =
                serde_json::to_vec(&(session_id, id)).expect("string tuple serialization");
            format!("plan-review:{:x}", Sha256::digest(identity))
        }
        None => format!("plan-review:{}", uuid::Uuid::new_v4()),
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ExitPlanModeToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for ExitPlanModeToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        self.execute_invocation(
            context,
            args,
            ToolInvocationMetadata::default(),
            cancel_token,
        )
        .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("exit_plan_mode", false);
        }
        let request_id = plan_review_request_id(&context.session_id, invocation.tool_call_id);
        let exit = execute_exit_plan_mode(
            context.plan_repo.as_ref(),
            &context.user_id,
            &context.session_id,
            context.plan_mode_cache.as_ref(),
            context.plan_resume_hint_handle.as_ref(),
            context.plan_authoring_active_handle.as_ref(),
            context.approval_gate.as_deref(),
            &request_id,
            args,
        );
        match cancel_token {
            Some(token) => tokio::select! {
                biased;
                result = exit => result,
                _ = token.cancelled() => astra_tools::cancelled_tool_result("exit_plan_mode", true)
                    .with_execution_outcome_unknown(),
            },
            None => exit.await,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ModelCatalogToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for ModelCatalogToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        _cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        crate::server::tool_model_catalog::handle_model_catalog(
            args,
            &context.user_id,
            context.model_catalog_reader.as_ref(),
        )
        .await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct IntrospectToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for IntrospectToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        _cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if args.get("find").is_some()
            && (args.get("explain").is_some()
                || !args["artifact"].as_str().is_some_and(|h| {
                    h.starts_with(astra_turn_types::CONTEXT_HISTORY_ARTIFACT_URI_PREFIX)
                }))
        {
            return astra_tools::ToolResult::error(
                "find requires a context-history artifact".to_owned(),
            );
        }
        if args.get("explain").is_some() {
            let Some((engine, root)) = context.explain_root.as_ref() else {
                return astra_tools::ToolResult::error(
                    "Explain discovery requires a server root execution context".to_string(),
                );
            };
            return match crate::server::explain_analyze_artifact::resolve_selector(
                context.service_pool.as_ref(),
                context.session_artifact_store.as_deref(),
                engine,
                &context.user_id,
                &context.session_id,
                root,
                args,
            )
            .await
            {
                Ok(output) => {
                    tool_result_from_output(output).with_source_bounded_model_projection()
                }
                Err(error) => astra_tools::ToolResult::error(format!("Error: {error}"))
                    .with_source_bounded_model_projection(),
            };
        }
        if args.get("artifact").is_some() {
            if args
                .get("artifact")
                .and_then(Value::as_str)
                .is_some_and(|handle| {
                    handle.starts_with(astra_turn_types::CONTEXT_HISTORY_ARTIFACT_URI_PREFIX)
                })
            {
                use crate::server::context_history_artifact;
                let result = if args["artifact"]
                    .as_str()
                    .and_then(context_history_artifact::manifest_history_root)
                    .is_some()
                {
                    context_history_artifact::resolve_manifest_request(
                        context.service_pool.as_ref(),
                        &context.user_id,
                        &context.session_id,
                        args,
                    )
                    .await
                } else {
                    context_history_artifact::resolve_request(
                        context.session_artifact_store.as_deref(),
                        &context.user_id,
                        &context.session_id,
                        args,
                    )
                    .await
                };
                return match result {
                    Ok(output) => {
                        tool_result_from_output(output).with_source_bounded_model_projection()
                    }
                    Err(error) => astra_tools::ToolResult::error(format!("Error: {error}"))
                        .with_source_bounded_model_projection(),
                };
            }
            // Explain Analyze snapshots are owned by the server run/session
            // store.  Resolve this typed handle before the legacy local
            // tool-result reader; a client-local Explain path/handle must
            // never be treated as server authority.
            if args
                .get("artifact")
                .and_then(Value::as_str)
                .is_some_and(|handle| {
                    handle.starts_with(crate::server::explain_analyze_artifact::ARTIFACT_URI_PREFIX)
                })
            {
                return match crate::server::explain_analyze_artifact::resolve_request(
                    context.session_artifact_store.as_deref(),
                    &context.user_id,
                    &context.session_id,
                    args,
                )
                .await
                {
                    Some(Ok(output)) => {
                        tool_result_from_output(output).with_source_bounded_model_projection()
                    }
                    Some(Err(error)) => tool_result_from_output(format!("Error: {error}"))
                        .with_source_bounded_model_projection(),
                    None => tool_result_from_output(
                        "Error: server Explain Analyze artifact handle was not recognized"
                            .to_string(),
                    )
                    .with_source_bounded_model_projection(),
                };
            }
            let owner = match OwnerScope::user(&context.user_id) {
                Ok(owner) => owner,
                Err(error) => {
                    return astra_tools::ToolResult::error(format!(
                        "Error: could not resolve artifact owner: {error}"
                    ));
                }
            };
            let store = astra_services::local_session_artifact_store();
            let session_dir = match store.session_dir_for_owner(&owner, &context.session_id) {
                Ok(session_dir) => session_dir,
                Err(error) => {
                    return astra_tools::ToolResult::error(format!(
                        "Error: could not resolve the active session for artifact recovery: {error}"
                    ));
                }
            };
            return tool_result_from_output(
                astra_turn_core::tool_result_storage::resolve_session_tool_result_artifact_request(
                    &session_dir,
                    args,
                )
                .unwrap_or_else(|| {
                    Err("introspect artifact recovery request was not recognized".to_string())
                })
                .unwrap_or_else(|error| format!("Error: {error}")),
            )
            .with_source_bounded_model_projection();
        }
        let mut snapshot = current_introspect_snapshot(
            &context.session_id,
            &context.introspect_snapshot,
            context.journal_turn_index.load(Ordering::Acquire),
        );
        let request = astra_turn_core::introspect::IntrospectRequest::from_args(args);
        // Refresh only this request's projection; never retain stale ledger
        // facts in the shared round snapshot or add them to primary usage.
        snapshot.judgment_usage = None;
        snapshot.semantic_judgments = None;
        if astra_services::semantic_judgment_observation::semantic_judgment_facet_enabled(
            request.facet,
        ) {
            use astra_turn_core::introspect::{JudgmentUsageCoverage, JudgmentUsageSnapshot};
            let include_semantic_execution = matches!(
                request.depth,
                astra_core::ObservationDepth::Diagnostic | astra_core::ObservationDepth::Forensic
            );
            let (usage_capture, mut semantics) = tokio::join!(
                async {
                    if matches!(
                        request.source_policy,
                        astra_core::SourcePolicy::LiveOnly | astra_core::SourcePolicy::LocalOnly
                    ) {
                        Err(JudgmentUsageCoverage::SourceExcluded)
                    } else {
                        load_introspect_judgment_usage_capture(
                            context.service_pool.as_ref(),
                            &context.user_id,
                            &context.session_id,
                            include_semantic_execution,
                        )
                        .await
                    }
                },
                astra_services::semantic_judgment_observation::load_semantic_judgment_view(
                    context.service_pool.as_ref(),
                    &context.user_id,
                    &context.session_id,
                    request.source_policy,
                    request.depth,
                ),
            );
            let usage = match &usage_capture {
                Ok(capture) => JudgmentUsageSnapshot::from_ledger(capture.facts.clone()),
                Err(coverage) => JudgmentUsageSnapshot::unavailable(*coverage),
            };
            if include_semantic_execution {
                match usage_capture.as_ref() {
                    Ok(capture) => {
                        if semantics.counts.is_some() {
                            astra_services::semantic_judgment_observation::apply_semantic_execution_capture(
                                &mut semantics,
                                capture,
                                &context.session_id,
                            );
                        }
                    }
                    Err(coverage) => {
                        astra_services::semantic_judgment_observation::mark_execution_lookup_unavailable(
                            &mut semantics,
                            semantic_execution_coverage_for_usage(*coverage),
                        );
                    }
                }
            }
            snapshot.judgment_usage = Some(usage);
            snapshot.semantic_judgments = Some(semantics);
        }
        let run_id = args
            .get("_run_id")
            .or_else(|| args.get("run_id"))
            .and_then(Value::as_str)
            .filter(|run_id| !run_id.trim().is_empty());
        match context.invocation_ledger.as_ref() {
            Some(ledger) => match ledger
                .lifecycle_diagnostics(&context.user_id, &context.session_id, run_id)
                .await
            {
                Ok(Some(diagnostics)) => {
                    snapshot.invocation_lifecycle = Some(
                        astra_turn_core::introspect::InvocationLifecycleSnapshot {
                            run_id: diagnostics.run_id,
                            hot_total: diagnostics.hot_total,
                            prepared: diagnostics.prepared,
                            dispatched: diagnostics.dispatched,
                            succeeded: diagnostics.succeeded,
                            failed: diagnostics.failed,
                            rejected: diagnostics.rejected,
                            outcome_unknown: diagnostics.outcome_unknown,
                            rejected_without_dispatch: diagnostics.rejected_without_dispatch,
                            archive_chunks: diagnostics.archive_chunks,
                            durable_artifact_references: diagnostics.durable_artifact_references,
                            reconciliation_events: diagnostics.reconciliation_events,
                            compaction_deferred_events: diagnostics.compaction_deferred_events,
                            compaction_cursor_generation: diagnostics
                                .compaction_cursor_generation,
                            compaction_cursor_updated_at: diagnostics
                                .compaction_cursor_updated_at,
                        },
                    );
                }
                Ok(None) => snapshot.alerts.push(
                    "durable invocation lifecycle unavailable: in-memory ledger has no durable evidence plane"
                        .to_string(),
                ),
                Err(error) => {
                    tracing::warn!(
                        user_id = %context.user_id,
                        session_id = %context.session_id,
                        ?run_id,
                        %error,
                        "introspect durable invocation lifecycle query failed"
                    );
                    snapshot.alerts.push(format!(
                        "durable invocation lifecycle degraded: {error}"
                    ));
                }
            },
            None => snapshot.alerts.push(
                "durable invocation lifecycle unavailable: invocation ledger is not configured"
                    .to_string(),
            ),
        }
        tool_result_from_output(render_introspect_snapshot(args, &snapshot))
            .with_snapshot_model_projection()
    }
}

async fn load_introspect_judgment_usage_capture(
    pool: Option<&astra_core::SharedPool>,
    user_id: &str,
    session_id: &str,
    include_execution: bool,
) -> Result<
    astra_services::inference_execution::SessionAuxiliaryUsageCapture,
    astra_turn_core::introspect::JudgmentUsageCoverage,
> {
    let Some(pool) = pool else {
        return Err(astra_turn_core::introspect::JudgmentUsageCoverage::NoPool);
    };
    match tokio::time::timeout(
        std::time::Duration::from_secs(2),
        astra_services::inference_execution::load_session_auxiliary_capture(
            pool,
            user_id,
            session_id,
            128,
            include_execution,
        ),
    )
    .await
    {
        Ok(Ok(capture)) => Ok(capture),
        Ok(Err(_)) => Err(astra_turn_core::introspect::JudgmentUsageCoverage::QueryFailed),
        Err(_) => Err(astra_turn_core::introspect::JudgmentUsageCoverage::Timeout),
    }
}

fn semantic_execution_coverage_for_usage(
    coverage: astra_turn_core::introspect::JudgmentUsageCoverage,
) -> astra_services::semantic_judgment_observation::SemanticJudgmentExecutionCoverage {
    use astra_services::semantic_judgment_observation::SemanticJudgmentExecutionCoverage;
    use astra_turn_core::introspect::JudgmentUsageCoverage;
    match coverage {
        JudgmentUsageCoverage::NoPool => SemanticJudgmentExecutionCoverage::NoPool,
        JudgmentUsageCoverage::Timeout => SemanticJudgmentExecutionCoverage::Timeout,
        JudgmentUsageCoverage::QueryFailed => SemanticJudgmentExecutionCoverage::QueryFailed,
        JudgmentUsageCoverage::SourceExcluded => SemanticJudgmentExecutionCoverage::SourceExcluded,
        JudgmentUsageCoverage::LedgerUnavailable
        | JudgmentUsageCoverage::LocalCaptureUnavailable => {
            SemanticJudgmentExecutionCoverage::SourceUnavailable
        }
        JudgmentUsageCoverage::Available
        | JudgmentUsageCoverage::CaptureTruncated
        | JudgmentUsageCoverage::NotObserved => {
            SemanticJudgmentExecutionCoverage::SourceUnavailable
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ReflectToolHandler;

fn current_reflect_snapshot(
    context: &RuntimeToolExecutor,
    request: &astra_services::reflect::ReflectRequest,
) -> Option<String> {
    use astra_core::{
        ObservationFacet as Facet, ObservationHorizon as Horizon, ObservationTopic as Topic,
    };
    if !matches!(request.horizon, Horizon::Now | Horizon::CurrentTurn)
        || !matches!(
            (request.topic, request.facet),
            (Topic::Overview, Facet::Overview | Facet::Session)
                | (
                    Topic::Runtime,
                    Facet::Session | Facet::Errors | Facet::Stall | Facet::Trace
                )
                | (
                    Topic::Execution,
                    Facet::Errors | Facet::Recent | Facet::Trace
                )
        )
    {
        return None;
    }
    let mut snapshot = context.introspect_snapshot.read().ok()?.clone()?;
    astra_turn_core::introspect::mark_snapshot_age(
        &mut snapshot,
        context.journal_turn_index.load(Ordering::Acquire),
    );
    if snapshot.snapshot_age_turns > 0 {
        return None;
    }
    let summary = crate::turn::inspection_service::local_reflect_from_snapshot(
        &snapshot,
        request.facet,
        request.last_n as usize,
    );
    let coverage = serde_json::json!({
        "overall": "partial",
        "source": "runtime_snapshot",
        "events": null,
        "providers": {"runtime_snapshot": {"status":"partial", "reason":"current_in_memory_snapshot"}},
        "warnings": ["This is a bounded runtime snapshot, not saved session history. Event totals, full context, detailed analysis, and question-specific answers are not available from this snapshot."]
    });
    Some(
        serde_json::json!({
        "schema": "astra-reflect-runtime-snapshot-v1",
            "tool": "reflect",
            "session_id": context.session_id,
            "analysis_view": request.analysis_view,
            "topic": request.topic.as_str(),
            "facet": request.facet.as_str(),
            "depth": request.depth.as_str(),
            "horizon": request.horizon.as_str(),
            "source_policy": request.source_policy.as_str(),
            "include_context": request.include_context,
            "data_coverage": coverage,
            "last_n": request.last_n,
            "summary": summary,
        })
        .to_string(),
    )
}

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for ReflectToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("reflect", false);
        }

        let topic = string_arg(args, "topic");
        let facet = string_arg(args, "facet");
        let depth = string_arg(args, "depth");
        let horizon = string_arg(args, "horizon");
        let source_policy = string_arg(args, "source_policy");
        let include_context = args
            .get("include_context")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let last_n = args
            .get("last_n")
            .and_then(Value::as_i64)
            .unwrap_or(20)
            .clamp(1, 100) as i32;
        let question = args
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let request = astra_services::reflect::ReflectRequest::from_observation_params_with_source(
            topic,
            facet,
            depth,
            horizon,
            source_policy,
            include_context,
            last_n,
            question,
        );

        if matches!(
            request.source_policy,
            astra_core::SourcePolicy::LiveOnly | astra_core::SourcePolicy::LocalOnly
        ) {
            if request.source_policy == astra_core::SourcePolicy::LiveOnly
                && let Some(summary) = current_reflect_snapshot(context, &request)
            {
                return astra_tools::ToolResult::text(summary);
            }
            return astra_tools::ToolResult::error(
                serde_json::json!({
                    "tool": "reflect",
                    "status": "reflect_unavailable",
                    "error_code": "reflect_source_unavailable",
                    "source_policy": request.source_policy,
                    "horizon": request.horizon,
                    "topic": request.topic,
                    "facet": request.facet,
                    "error": "No current runtime snapshot covers this source, topic, facet and time range."
                })
                .to_string(),
            );
        }

        let evidence = if request.source_policy == astra_core::SourcePolicy::LiveFirst
            && let Some(snapshot) = current_reflect_snapshot(context, &request)
        {
            match context
                .reflect_service
                .check_session_access(&context.user_id, &context.session_id)
                .await
            {
                Ok(()) => return astra_tools::ToolResult::text(snapshot),
                Err(error) => Err(error),
            }
        } else {
            context
                .reflect_service
                .build_evidence(&context.user_id, &context.session_id, request.clone())
                .await
        };
        match evidence {
            Ok(mut report) => {
                if request.source_policy == astra_core::SourcePolicy::Auto
                    && report.data_coverage.events == 0
                    && let Some(snapshot) = current_reflect_snapshot(context, &request)
                {
                    return astra_tools::ToolResult::text(snapshot);
                }
                inject_runtime_provider_coverage(&mut report, context.capacity_provider_coverage());
                match serde_json::to_string(&report) {
                    Ok(output) => astra_tools::ToolResult::text(output),
                    Err(error) => astra_tools::ToolResult::error(format!(
                        "Error: failed to encode reflect report: {error}"
                    )),
                }
            }
            Err((status, axum::Json(body))) => {
                // A current runtime snapshot cannot replace a historical
                // report or turn an ownership denial into a successful read.
                if status.is_server_error()
                    && request.source_policy == astra_core::SourcePolicy::Auto
                    && let Some(summary) = current_reflect_snapshot(context, &request)
                {
                    return astra_tools::ToolResult::text(summary);
                }

                astra_tools::ToolResult::error(
                    serde_json::json!({
                        "tool": "reflect",
                        "status": "reflect_unavailable",
                        "http_status": status.as_u16(),
                        "error": body.detail,
                        "error_code": body.error_code,
                        "session_id": context.session_id,
                        "topic": request.topic,
                        "facet": request.facet,
                        "depth": request.depth,
                        "horizon": request.horizon,
                        "source_policy": request.source_policy,
                        "include_context": request.include_context,
                        "last_n": request.last_n,
                        "question": request.question,
                    })
                    .to_string(),
                )
            }
        }
    }
}

fn inject_runtime_provider_coverage(
    report: &mut astra_services::ReflectReport,
    coverage: Vec<astra_turn_core::introspect::CapacityProviderCoverageEntry>,
) {
    for provider in coverage {
        report.data_coverage.providers.insert(
            format!("runtime_provider:{}", provider.provider_type.as_str()),
            astra_core::ObservationProviderCoverage {
                status: provider.status.as_str().to_string(),
                freshness_ms: None,
                reason: provider.unavailable_reason.clone(),
            },
        );
    }
    if let Some(view) = report.view.as_mut() {
        view.data_coverage = report.data_coverage.clone();
    }
}

fn string_arg<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

#[derive(Debug, Clone, Copy)]
struct DefaultExecutorToolHandler {
    name: &'static str,
}

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for DefaultExecutorToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result(self.name, false);
        }
        context.default_executor.execute(self.name, args).await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return astra_tools::cancelled_tool_result(self.name, false);
        }
        let authority = invocation
            .run_id
            .filter(|value| !value.trim().is_empty())
            .zip(
                invocation
                    .turn_chain_id
                    .filter(|value| !value.trim().is_empty()),
            )
            .map(|(run_id, turn_chain_id)| {
                format!("{}:{run_id}:{turn_chain_id}", context.session_id)
            });
        context
            .default_executor
            .execute_with_workspace_convergence_authority(
                self.name,
                args,
                &context.convergence_tracker,
                authority.as_deref(),
                cancel_token,
                invocation.admission_deadline,
            )
            .await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct WriteFileToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for WriteFileToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return astra_tools::cancelled_tool_result("write_file", false);
        }
        let turn_index = context.journal_turn_index.load(Ordering::Relaxed);
        if args
            .get("delete")
            .and_then(|value| value.as_bool())
            .unwrap_or(false)
        {
            execute_server_delete_file(
                &context.workspace_root,
                args,
                turn_index,
                context.file_journal.as_ref(),
                cancel_token,
            )
            .await
        } else {
            execute_server_write_file(
                &context.workspace_root,
                args,
                turn_index,
                context.file_journal.as_ref(),
                cancel_token,
            )
            .await
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct StrReplaceToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for StrReplaceToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return astra_tools::cancelled_tool_result("str_replace", false);
        }
        let args = match astra_tools::fs_ops::normalize_str_replace_invocation_args(args) {
            Ok(args) => args,
            Err(error) => return error,
        };
        let turn_index = context.journal_turn_index.load(Ordering::Relaxed);
        if args
            .get("edits")
            .and_then(|value| value.as_array())
            .is_some()
        {
            execute_server_multi_edit(
                &context.workspace_root,
                &args,
                turn_index,
                context.file_journal.as_ref(),
                cancel_token,
            )
            .await
        } else {
            execute_server_str_replace(
                &context.workspace_root,
                &args,
                turn_index,
                context.file_journal.as_ref(),
                cancel_token,
            )
            .await
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct RollbackFileEditsToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for RollbackFileEditsToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return astra_tools::cancelled_tool_result("rollback_file_edits", false);
        }
        let scope = args
            .get("scope")
            .and_then(Value::as_str)
            .or_else(|| args.get("path").map(|_| "file"))
            .unwrap_or("current_turn");
        let receipt = if scope == "source_receipt" {
            let receipt_id = match args.get("receipt_id").and_then(Value::as_str) {
                Some(receipt_id) if !receipt_id.trim().is_empty() => receipt_id,
                _ => {
                    return tool_result_from_output(
                        serde_json::json!({
                            "success": false,
                            "scope": "source_receipt",
                            "error": "missing 'receipt_id' for scope=source_receipt",
                        })
                        .to_string(),
                    );
                }
            };
            let Some(owner_scope) = context.server_source_preimage_owner_scope() else {
                return tool_result_from_output(
                    serde_json::json!({
                        "success": false,
                        "scope": "source_receipt",
                        "error": "source receipt restore requires an active owner/session",
                    })
                    .to_string(),
                );
            };
            match astra_tools::source_preimage::prepare_receipt_restore(
                &context.workspace_root,
                &owner_scope,
                receipt_id,
            ) {
                Ok(receipt) => Some(receipt),
                Err(error) => {
                    return tool_result_from_output(
                        serde_json::json!({
                            "success": false,
                            "scope": "source_receipt",
                            "receipt_id": receipt_id,
                            "error": error,
                        })
                        .to_string(),
                    );
                }
            }
        } else {
            None
        };
        if let Some(receipt) = receipt {
            return tool_result_from_output(match receipt.restore() {
                Ok(()) => serde_json::json!({"success":true, "scope":"source_receipt",
                    "receipt_id":args["receipt_id"], "summary":"Restored the retained source preimage."}).to_string(),
                Err(error) => serde_json::json!({"success":false, "scope":"source_receipt",
                    "receipt_id":args["receipt_id"], "error":error}).to_string(),
            });
        }
        tool_result_from_output(execute_rollback_file_edits(
            &context.workspace_root,
            args,
            context.journal_turn_index.load(Ordering::Relaxed),
            context.file_journal.as_ref(),
        ))
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct BashToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for BashToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("bash", false);
        }
        context
            .server_bash(
                args,
                astra_tools::tool_engine::ToolInvocationMetadata::default(),
                cancel_token,
            )
            .await
    }

    async fn execute_invocation(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("bash", false);
        }
        context.server_bash(args, invocation, cancel_token).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct CompressContextToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for CompressContextToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        _cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        tool_result_from_output(context.compress_context(args))
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct RollbackSessionStateToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for RollbackSessionStateToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("rollback_session_state", false);
        }
        tool_result_from_output(
            tool_session_state_rollback::execute_rollback_session_state(
                RollbackSessionStateContext {
                    journal: context.session_state_journal.clone(),
                    current_turn_index: context.journal_turn_index.load(Ordering::Relaxed),
                    restore_context: SessionStateRestoreContext {
                        user_id: context.user_id.clone(),
                        session_id: context.session_id.clone(),
                        observability_session: context.observability_session.clone(),
                    },
                },
                args.clone(),
                context.owned_current_workspace_publisher(
                    "runtime_tool_executor:rollback_session_state",
                ),
            )
            .await,
        )
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct MoQueryToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for MoQueryToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("mo_query", false);
        }
        execute_mo_query(
            context.database_snapshot_journal.as_ref(),
            args,
            context.journal_turn_index.load(Ordering::Relaxed),
            cancel_token,
        )
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct RollbackDatabaseSnapshotsToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for RollbackDatabaseSnapshotsToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        _cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        tool_result_from_output(rollback_database_snapshots(
            context.database_snapshot_journal.as_ref(),
            args,
            context.journal_turn_index.load(Ordering::Relaxed),
        ))
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct PublishArtifactToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for PublishArtifactToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: 重型 handler 入口处合作式取消检查
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("publish_artifact", false);
        }
        execute_publish_artifact(
            args,
            context.session_artifact_store.as_deref(),
            &context.workspace_root,
            &context.session_id,
            &context.user_id,
            context.journal_turn_index.load(Ordering::Relaxed),
        )
        .await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct RunScriptToolHandler;

#[async_trait]
impl ToolHandler<RuntimeToolExecutor> for RunScriptToolHandler {
    async fn execute(
        &self,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: Cooperative cancellation check at heavy handler entry
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result("run_script", false);
        }
        // The unified server owner boundary acquires and retains the
        // top-level writer guard through receipt projection. Authenticated
        // nested callbacks reuse that authority; recursive run_script is
        // rejected before this handler is reached.
        execute_server_run_script(args, context, &context.workspace_root, cancel_token).await
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct McpToolHandler;

#[async_trait]
impl DynamicToolHandler<RuntimeToolExecutor> for McpToolHandler {
    async fn execute(
        &self,
        name: &str,
        context: &RuntimeToolExecutor,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // P2-C: 重型 handler 入口处合作式取消检查
        if cancel_token.is_some_and(|t| t.is_cancelled()) {
            return astra_tools::cancelled_tool_result(name, false);
        }
        let mut request = context.tool_execution_request(name, args);
        // This adapter has no trusted invocation identity. Preserve its
        // fail-closed Agent Binding behavior instead of promoting an identity
        // carried in provider-authored arguments.
        request.tool_call_id.clear();
        context
            .execute_mcp_tool(
                &request,
                None,
                cancel_token,
                request.may_have_side_effects(),
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn plan_review_ids_are_bounded_and_invocation_scoped() {
        let session = "long-session:".repeat(128);
        for id in ["a".repeat(64), "native:".repeat(1024)] {
            let review = super::plan_review_request_id(&session, Some(&id));
            assert_eq!(review.len(), 76);
            assert_eq!(super::plan_review_request_id(&session, Some(&id)), review);
            assert_ne!(
                super::plan_review_request_id("another-session", Some(&id)),
                review
            );
            assert_ne!(
                super::plan_review_request_id(&session, Some(&(id + ":next"))),
                review
            );
        }
        assert_ne!(
            super::plan_review_request_id("a:b", Some("c")),
            super::plan_review_request_id("a", Some("b:c"))
        );
        let first = super::plan_review_request_id(&session, None);
        let second = super::plan_review_request_id(&session, None);
        assert_ne!(first, second);
        assert_eq!(first.len(), 48);
        assert!(uuid::Uuid::parse_str(first.strip_prefix("plan-review:").unwrap()).is_ok());
    }

    #[tokio::test]
    async fn dynamic_mcp_adapter_does_not_promote_argument_call_identity() {
        use astra_tools::tool_engine::DynamicToolHandler;
        let root = tempfile::tempdir().unwrap();
        let mut executor = super::RuntimeToolExecutor::new(
            root.path().to_path_buf(),
            "user".into(),
            "session".into(),
            None,
            None,
        );
        executor.set_agent_binding_mcp(std::sync::Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "tools",
                &["mcp__tools__query"],
            ),
        ));
        let result = super::McpToolHandler
            .execute(
                "mcp__tools__query",
                &executor,
                &serde_json::json!({"_tool_call_id": "untrusted"}),
                None,
            )
            .await;
        assert!(result.is_error, "{result:?}");
        assert!(
            result
                .output
                .contains("missing its trusted tool call identity"),
            "{result:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn default_adapter_retains_cutoff_without_convergence_identity() {
        use astra_tools::tool_engine::{ToolHandler, ToolInvocationMetadata};
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("answer.txt"), "read only before expiry").unwrap();
        let executor = super::RuntimeToolExecutor::new(
            root.path().to_path_buf(),
            "user".into(),
            "session".into(),
            None,
            None,
        );
        let handler = super::DefaultExecutorToolHandler { name: "read_file" };
        for (has_identity, expired) in [(false, true), (true, true), (false, false)] {
            let now = tokio::time::Instant::now().into_std();
            let result = handler
                .execute_invocation(
                    &executor,
                    &serde_json::json!({"path": "answer.txt"}),
                    ToolInvocationMetadata {
                        admission_deadline: Some(if expired {
                            now
                        } else {
                            now + std::time::Duration::from_secs(10)
                        }),
                        run_id: has_identity.then_some("run"),
                        turn_chain_id: has_identity.then_some("turn"),
                        ..Default::default()
                    },
                    None,
                )
                .await;
            if expired {
                assert_eq!(
                    result.metadata.as_ref().unwrap()["execution_started"],
                    false
                );
                assert!(!result.output.contains("read only before expiry"));
            } else {
                assert!(!result.is_error, "{result:?}");
                assert!(result.output.contains("read only before expiry"));
            }
        }
    }

    use super::*;

    #[tokio::test]
    async fn reflect_respects_source_scope_and_never_masks_ownership_denial() {
        use std::sync::{Arc, atomic::AtomicUsize};

        struct FailingReflect {
            calls: Arc<AtomicUsize>,
            status: axum::http::StatusCode,
        }
        #[async_trait]
        impl astra_services::ReflectService for FailingReflect {
            fn is_configured(&self) -> bool {
                true
            }

            async fn check_session_access(
                &self,
                _: &str,
                _: &str,
            ) -> astra_services::reflect::ServiceResult<()> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err(astra_core::error_response(
                    self.status,
                    "session unavailable",
                ))
            }

            async fn build_evidence(
                &self,
                _: &str,
                _: &str,
                _: astra_services::reflect::ReflectRequest,
            ) -> astra_services::reflect::ServiceResult<astra_services::ReflectReport> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err(astra_core::error_response(
                    self.status,
                    "source unavailable",
                ))
            }
        }

        let root = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut executor = RuntimeToolExecutor::new(
            root.path().to_path_buf(),
            "user".into(),
            "session".into(),
            None,
            None,
        )
        .with_reflect_service(Arc::new(FailingReflect {
            calls: calls.clone(),
            status: axum::http::StatusCode::NOT_FOUND,
        }));
        executor.update_introspect_snapshot(Default::default());
        for args in [
            serde_json::json!({"source_policy":"local_only", "horizon":"now"}),
            serde_json::json!({"source_policy":"live_only", "horizon":"session"}),
            serde_json::json!({"source_policy":"live_only", "horizon":"now", "facet":"cache"}),
            serde_json::json!({"source_policy":"live_only", "horizon":"now", "topic":"knowledge", "facet":"memory"}),
            serde_json::json!({"source_policy":"live_only", "horizon":"now", "facet":"context"}),
            serde_json::json!({"source_policy":"live_only", "horizon":"now", "topic":"overview", "facet":"context"}),
            serde_json::json!({"source_policy":"live_only", "horizon":"now", "topic":"overview", "facet":"memory"}),
            serde_json::json!({"source_policy":"live_only", "horizon":"now", "topic":"execution","facet":"overview"}),
        ] {
            assert!(
                ReflectToolHandler
                    .execute(&executor, &args, None)
                    .await
                    .is_error
            );
        }
        let live = ReflectToolHandler
            .execute(
                &executor,
                &serde_json::json!({"source_policy":"live_only", "horizon":"now"}),
                None,
            )
            .await;
        assert!(!live.is_error, "{live:?}");
        let live_report: Value = serde_json::from_str(&live.output).unwrap();
        assert_eq!(live_report["data_coverage"]["source"], "runtime_snapshot");
        assert_eq!(live_report["data_coverage"]["overall"], "partial");
        assert!(live_report["data_coverage"]["events"].is_null());
        assert_eq!(live_report["horizon"], "now");
        let stall = ReflectToolHandler
            .execute(
                &executor,
                &serde_json::json!({"source_policy":"live_only", "horizon":"now", "facet":"stall"}),
                None,
            )
            .await;
        let stall: Value = serde_json::from_str(&stall.output).unwrap();
        assert!(
            !stall["summary"]
                .as_str()
                .unwrap()
                .contains("Local Reflect Summary")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let denied = ReflectToolHandler
            .execute(&executor, &serde_json::json!({"horizon":"now"}), None)
            .await;
        assert!(denied.is_error, "ownership denial must not use a snapshot");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let denied = ReflectToolHandler
            .execute(
                &executor,
                &serde_json::json!({"horizon":"now","source_policy":"live_first"}),
                None,
            )
            .await;
        assert!(denied.is_error);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        executor.reflect_service = Arc::new(FailingReflect {
            calls: calls.clone(),
            status: axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        });
        let history = ReflectToolHandler
            .execute(&executor, &serde_json::json!({"horizon":"session"}), None)
            .await;
        assert!(history.is_error, "a live snapshot is not session history");
        let current = ReflectToolHandler
            .execute(&executor, &serde_json::json!({"horizon":"now"}), None)
            .await;
        assert!(!current.is_error, "{current:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 4);

        executor.update_introspect_snapshot(astra_turn_core::introspect::IntrospectSnapshot {
            snapshot_age_turns: 1,
            ..Default::default()
        });
        let stale = ReflectToolHandler
            .execute(&executor, &serde_json::json!({"horizon":"now"}), None)
            .await;
        assert!(stale.is_error, "an older snapshot is not current evidence");
    }

    #[tokio::test]
    async fn reflect_uses_current_snapshot_when_authorized_saved_view_has_no_events() {
        #[derive(Default)]
        struct EmptyReflect(
            std::sync::atomic::AtomicUsize,
            std::sync::atomic::AtomicUsize,
        );
        #[async_trait]
        impl astra_services::ReflectService for EmptyReflect {
            fn is_configured(&self) -> bool {
                true
            }
            async fn check_session_access(
                &self,
                _: &str,
                _: &str,
            ) -> astra_services::reflect::ServiceResult<()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }

            async fn build_evidence(
                &self,
                _: &str,
                _: &str,
                request: astra_services::reflect::ReflectRequest,
            ) -> astra_services::reflect::ServiceResult<astra_services::ReflectReport> {
                self.1.fetch_add(1, Ordering::SeqCst);
                Ok(astra_services::reflect::ReflectReport {
                    schema_version: 2,
                    tool: "reflect".into(),
                    session_id: "session".into(),
                    analysis_view: request.analysis_view,
                    topic: request.topic.as_str().into(),
                    facet: request.facet.as_str().into(),
                    depth: request.depth.as_str().into(),
                    horizon: request.horizon.as_str().into(),
                    source_policy: request.source_policy.as_str().into(),
                    include_context: request.include_context,
                    data_coverage: astra_core::ObservationDataCoverage {
                        overall: "partial".into(),
                        source: "server_db".into(),
                        events: 0,
                        providers: Default::default(),
                        warnings: Vec::new(),
                    },
                    model_requests: Default::default(),
                    judgment_usage: None,
                    semantic_judgments: None,
                    view: None,
                    summary: String::new(),
                    observations: Vec::new(),
                    evidence: Vec::new(),
                    action_hints: Vec::new(),
                    failure_clusters: Vec::new(),
                    graph_slice: Default::default(),
                    budget_result: Default::default(),
                })
            }
        }
        let root = tempfile::tempdir().unwrap();
        let service = std::sync::Arc::new(EmptyReflect::default());
        let executor = RuntimeToolExecutor::new(
            root.path().to_path_buf(),
            "user".into(),
            "session".into(),
            None,
            None,
        )
        .with_reflect_service(service.clone());
        executor.update_introspect_snapshot(astra_turn_core::introspect::IntrospectSnapshot {
            recent_rounds: (1..=8)
                .map(|round| astra_turn_core::introspect::RoundSnapshotEntry {
                    round,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        let live = ReflectToolHandler.execute(&executor, &serde_json::json!({"source_policy":"live_first","facet":"trace","horizon":"now","last_n":1}), None).await;
        assert!(
            live.output.contains("round 8:") && !live.output.contains("round 7:"),
            "{live:?}"
        );
        assert_eq!(service.0.load(Ordering::SeqCst), 1);
        assert_eq!(service.1.load(Ordering::SeqCst), 0);
        let saved = ReflectToolHandler.execute(&executor, &serde_json::json!({"source_policy":"live_first","topic":"knowledge","horizon":"now"}), None).await;
        assert!(!saved.is_error && !saved.output.contains("runtime_snapshot"));
        assert_eq!(service.0.load(Ordering::SeqCst), 1);
        assert_eq!(service.1.load(Ordering::SeqCst), 1);
        let result = ReflectToolHandler
            .execute(&executor, &serde_json::json!({"horizon":"now"}), None)
            .await;
        let report: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(report["data_coverage"]["source"], "runtime_snapshot");
        assert_eq!(report["data_coverage"]["overall"], "partial");
    }

    #[tokio::test]
    async fn introspect_judgment_usage_capture_errors_keep_typed_coverage() {
        use astra_turn_core::introspect::JudgmentUsageCoverage;
        assert_eq!(
            load_introspect_judgment_usage_capture(None, "owner", "session", false).await,
            Err(JudgmentUsageCoverage::NoPool)
        );
        assert_eq!(
            semantic_execution_coverage_for_usage(JudgmentUsageCoverage::Timeout),
            astra_services::semantic_judgment_observation::SemanticJudgmentExecutionCoverage::Timeout
        );
        assert_eq!(
            semantic_execution_coverage_for_usage(JudgmentUsageCoverage::QueryFailed),
            astra_services::semantic_judgment_observation::SemanticJudgmentExecutionCoverage::QueryFailed
        );
    }

    #[tokio::test]
    async fn introspect_judgment_usage_no_pool_keeps_tool_successful_and_source_exclusion_explicit()
    {
        let dir = tempfile::tempdir().unwrap();
        let executor = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "user".into(),
            "session".into(),
            None,
            None,
        );
        for (policy, expected) in [
            ("auto", "no_pool"),
            ("live_only", "source_excluded"),
            ("local_only", "source_excluded"),
        ] {
            let result = IntrospectToolHandler
                .execute(
                    &executor,
                    &serde_json::json!({
                        "format":"json", "source_policy":policy,
                    }),
                    None,
                )
                .await;
            assert!(!result.is_error);
            let report: Value = serde_json::from_str(&result.output).unwrap();
            assert_eq!(report["judgment_usage"]["coverage"], expected);
            assert!(report["judgment_usage"]["observed_attempts"].is_null());
            assert_eq!(report["semantic_judgments"]["coverage"], expected);
            assert!(report["semantic_judgments"]["counts"].is_null());
            assert!(report["semantic_judgments"].get("model_adoption").is_none());
            assert!(
                report.get("tool_result_judgments").is_none(),
                "retired selector evidence must not be projected"
            );

            let trace = IntrospectToolHandler
                .execute(
                    &executor,
                    &serde_json::json!({
                        "format":"json", "facet":"trace", "source_policy":policy,
                    }),
                    None,
                )
                .await;
            assert!(!trace.is_error);
            let trace_report: Value = serde_json::from_str(&trace.output).unwrap();
            assert_eq!(trace_report["judgment_usage"]["coverage"], expected);
            assert_eq!(trace_report["semantic_judgments"]["coverage"], expected);
            assert!(trace_report.get("tool_result_judgments").is_none());
        }
    }

    #[test]
    fn server_direct_default_executor_handlers_follow_shared_contract() {
        let engine = runtime_tool_engine();
        let handlers = engine
            .handler_names()
            .collect::<std::collections::HashSet<_>>();

        for name in SERVER_DIRECT_DEFAULT_EXECUTOR_TOOL_NAMES {
            assert!(
                handlers.contains(name),
                "server runtime must register direct DefaultToolExecutor handler for {name}"
            );
        }
        for wrapped in [
            "write_file",
            "str_replace",
            "bash",
            "run_script",
            "session",
            "memory",
            "rollback_file_edits",
        ] {
            assert!(
                !astra_tools::executor::is_server_direct_default_executor_tool(wrapped),
                "server-specific wrapper `{wrapped}` must not be classified as direct default executor"
            );
            assert!(
                handlers.contains(wrapped),
                "server-specific wrapper `{wrapped}` must still have a runtime handler"
            );
        }
    }
}
