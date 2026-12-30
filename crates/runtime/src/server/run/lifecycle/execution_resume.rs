//! Same-turn handoff consumption by the existing run lifecycle owner.

use super::*;
use astra_services::SessionContextCoordinator;

const PREVIOUS_TOOL_ADVISORY: &str = "Earlier tool calls have unconfirmed outcomes. A call may still be running or may have changed state. Review the previous tool history and inspect the current state before repeating it.";

fn invalid_resume(detail: impl Into<String>) -> (StatusCode, Json<ErrorResponse>) {
    invalid_resume_with_message(
        detail,
        "This task could not be resumed. Check its current status before continuing.",
    )
}

fn invalid_resume_with_message(
    detail: impl Into<String>,
    message: &'static str,
) -> (StatusCode, Json<ErrorResponse>) {
    tracing::warn!(detail = %detail.into(), "execution resume is unavailable");
    error_response_coded(
        StatusCode::CONFLICT,
        message,
        "execution_resume_unavailable",
    )
}

/// Decode saved progress at the presentation boundary without exposing its
/// storage format or suggesting that a status refresh repairs corruption.
fn decode_resume_progress(
    body: &str,
) -> Result<server_loop_host::RuntimeExecutionHandoff, (StatusCode, Json<ErrorResponse>)> {
    let message = "This task's saved progress could not be read. Continue the conversation to start a new turn.";
    astra_services::runs::validate_run_checkpoint_size(body)
        .map_err(|detail| invalid_resume_with_message(detail, message))?;
    let astra_services::runs::DurableExecutionHandoff::V1 { heavy, .. } = serde_json::from_str::<
        astra_services::runs::DurableExecutionHandoff<server_loop_host::RuntimeExecutionHandoff>,
    >(body)
    .map_err(|error| invalid_resume_with_message(error.to_string(), message))?;
    Ok(heavy)
}

fn resume_custody_error(
    error: astra_services::SessionContextCoordinatorError,
) -> (StatusCode, Json<ErrorResponse>) {
    use astra_services::SessionContextCoordinatorError as Error;
    let (status, code, message) = match &error {
        Error::Database {
            operation: "commit_execution_resume",
            ..
        } => (
            StatusCode::SERVICE_UNAVAILABLE,
            "execution_resume_outcome_unknown",
            "The resume result could not be confirmed. Refresh the task status before trying again.",
        ),
        Error::Database { .. } => (
            StatusCode::SERVICE_UNAVAILABLE,
            "execution_resume_storage_unavailable",
            "Task recovery is temporarily unavailable. Please try again shortly.",
        ),
        Error::DatabaseJson { .. } => (
            StatusCode::SERVICE_UNAVAILABLE,
            "execution_resume_storage_unavailable",
            "This task's saved progress could not be read. Continue the conversation to start a new turn.",
        ),
        Error::Unauthorized => (
            StatusCode::FORBIDDEN,
            "execution_resume_unauthorized",
            "You no longer have permission to resume this task.",
        ),
        Error::NeedsRepair(_) => (
            StatusCode::CONFLICT,
            "execution_resume_fenced",
            "This task's saved progress is unavailable. Continue the conversation to start a new turn.",
        ),
        _ => (
            StatusCode::CONFLICT,
            "execution_resume_fenced",
            "The task changed while it was being resumed. Refresh its status before trying again.",
        ),
    };
    tracing::warn!(%error, error_code = code, "execution resume was not confirmed");
    error_response_coded(status, message, code)
}

fn admission_field<T: serde::de::DeserializeOwned>(
    admission: &Map<String, Value>,
    name: &str,
) -> Result<T, (StatusCode, Json<ErrorResponse>)> {
    let value = admission
        .get(name)
        .ok_or_else(|| invalid_resume(format!("original admission is missing {name}")))?;
    serde_json::from_value(value.clone())
        .map_err(|_| invalid_resume(format!("original admission has invalid {name}")))
}

impl AgenticRunLifecycleService {
    pub(super) async fn resume_execution_handoff(
        &self,
        durable: &DurableRunRecord,
    ) -> Result<bool, (StatusCode, Json<ErrorResponse>)> {
        let checkpoint = self
            .run_engine
            .load_latest_checkpoint(&durable.user_id, &durable.run_id, Some("execution_handoff"))
            .await
            .map_err(|error| Self::durable_persist_error("load execution handoff", error))?;
        let Some(checkpoint) = checkpoint else {
            return Ok(false);
        };
        if self.execution_handoff_requested.is_cancelled() {
            return Err(invalid_resume(
                "server is draining; resume on a live execution owner",
            ));
        }
        // A saved profile has no credentials. Routes whose authority was only
        // request-scoped must supply current runtime context rather than silently
        // acquiring the Server's file or network capabilities.
        let Some(astra_services::runs::DurableAdmissionSource::V1 {
            model_source: astra_services::runs::ModelAdmissionSource::CatalogOffering,
            capability_source: astra_services::runs::RuntimeCapabilitySource::ServerManaged,
        }) = durable
            .admission_source()
            .map_err(|_| invalid_resume("invalid original admission source"))?
        else {
            return Err(invalid_resume_with_message(
                "this handoff requires renewed runtime credentials and bindings",
                "This task cannot be resumed here. Continue the conversation in the client where it started.",
            ));
        };
        if durable.depth != 0 || durable.work_binding.is_some() {
            return Err(invalid_resume_with_message(
                "this handoff requires its original parent or Work authority",
                "This task cannot be resumed separately. Open its original conversation to continue.",
            ));
        }
        let parked = decode_resume_progress(&checkpoint.checkpoint_json)?;
        if !matches!(
            parked.primary_work,
            runtime_tool_executor::PrimaryWorkHandoff::NoBinding
        ) {
            return Err(invalid_resume_with_message(
                "this checkpoint requires its exact primary Work authority",
                "This task cannot be resumed separately. Open its original conversation to continue.",
            ));
        }
        let pool = self
            .shared_pool
            .as_ref()
            .ok_or_else(|| invalid_resume("durable execution requires a database"))?;
        let coordinator = Arc::new(astra_services::DatabaseSessionContextCoordinator::new(
            pool.clone(),
        ));
        let owner = self
            .run_engine
            .execution_owner_pod_id()
            .ok_or_else(|| invalid_resume("execution owner identity is unavailable"))?;
        // This store-created view owns canonical provenance, but grants no
        // execution. Fresh authentication and model admission precede custody.
        let admission_view = self
            .run_engine
            .load_run_admission(&durable.user_id, &durable.run_id)
            .await
            .map_err(|error| Self::durable_persist_error("load execution admission", error))?
            .ok_or_else(|| invalid_resume("original execution admission is missing"))?;
        let admitted_run = admission_view.run();
        if admitted_run.session_id != durable.session_id
            || admitted_run.run_generation != durable.run_generation
            || admitted_run.opening_hash != durable.opening_hash
        {
            return Err(invalid_resume(
                "execution admission changed before recovery",
            ));
        }
        let opening_hash = admitted_run
            .opening_hash
            .as_deref()
            .ok_or_else(|| invalid_resume("original Run opening is missing"))?;
        let principal = self
            .auth_service
            .reauthorize_execution_handoff(&admission_view)
            .await?;
        let admission = admitted_run
            .original_admission_data()
            .map_err(|_| invalid_resume("invalid original admission"))?;
        if matches!(
            admitted_run
                .execution_restrictions()
                .map_err(|_| invalid_resume("invalid execution restrictions"))?,
            Some(astra_services::runs::DurableExecutionRestrictions::ScopedTools { .. })
        ) {
            return Err(invalid_resume(
                "scoped tools require the original CLI provider",
            ));
        }
        let original_selection: ModelSelection = admission_field(admission, "model_selection")?;
        let original_resolved: ResolvedModelSelection =
            admission_field(admission, "resolved_model_selection")?;
        // The immutable opening describes the first model, while these two
        // existing run facts describe the current model. A recovery must not
        // silently revert a user choice or an Auto decision.
        let effective_model = self
            .run_engine
            .inherited_run_model(&durable.user_id, &durable.session_id, &durable.run_id)
            .await
            .map_err(|error| Self::durable_persist_error("load effective model", error))?;
        let (applied, routing) = match effective_model {
            astra_services::runs::InheritedRunModel::Explicit(choice) => (Some(choice), None),
            astra_services::runs::InheritedRunModel::Auto(decision) => (None, Some(decision)),
            astra_services::runs::InheritedRunModel::Original => (None, None),
        };
        let offering_id = applied
            .as_ref()
            .map(|choice| &choice.resolved.offering_id)
            .or_else(|| {
                routing
                    .as_ref()
                    .map(|decision| &decision.selected_offering_id)
            })
            .unwrap_or(&original_selection.offering_id);
        let execution = self
            .model_service
            .admit_model_offering(admitted_run.user_id.clone(), offering_id.clone())
            .await?;
        astra_services::models::validate_model_execution_purpose(
            &execution,
            astra_core::model_wire::purpose::ModelRequestPurpose::Chat,
        )?;
        if admitted_run.model_offering_id.as_deref() != Some(execution.offering_id.as_str())
            || admitted_run.resolved_model_name.as_deref() != Some(execution.model_name.as_str())
        {
            return Err(invalid_resume("the effective model identity changed"));
        }
        if let Some(choice) = &applied {
            if choice.selection.model.offering_id != execution.offering_id
                || choice.resolved.model_name != execution.model_name
                || choice.resolved.source_identity != execution.source_identity
            {
                return Err(invalid_resume("the selected model identity changed"));
            }
            let thinking =
                astra_turn_core::thinking_config::ThinkingConfig::from(&choice.reasoning);
            crate::server::model_execution_admission::validate_reasoning_control(
                &execution, &thinking,
            )
            .map_err(invalid_resume)?;
        } else if let Some(decision) = &routing {
            if decision.selected_model != execution.model_name
                || decision.selected_contract_root
                    != crate::server::model_execution_admission::model_execution_contract_root(
                        &execution,
                    )
            {
                return Err(invalid_resume("the Auto model contract changed"));
            }
        } else if original_resolved.offering_id != execution.offering_id
            || original_resolved.model_name != execution.model_name
            || original_resolved.source_identity != execution.source_identity
        {
            return Err(invalid_resume("the original model identity changed"));
        }
        let bytes = checkpoint.checkpoint_json.len() as u64;
        let work = astra_services::AdmissionWork {
            resident_bytes: bytes.saturating_mul(2),
            context_tokens: bytes.saturating_add(3) / 4,
            provider_slots: 1,
            cpu_units: bytes,
            io_bytes: bytes,
        };
        let weighted = self
            .weighted_admission
            .try_admit(&durable.user_id, work)
            .map_err(|error| {
                tracing::warn!(%error, "execution resume capacity admission rejected");
                error_response_coded(
                    StatusCode::TOO_MANY_REQUESTS,
                    "The service is busy. Please try resuming this task shortly.",
                    "weighted_session_admission_rejected",
                )
            })?;
        let (mut tracked, cancel, pause, token, lease_lost) = Self::build_tracked_run_state(
            durable.run_id.clone(),
            durable.session_id.clone(),
            durable.user_id.clone(),
        );
        // No synthetic run_started or fresh user input is introduced by resume.
        tracked.events = durable.events.clone();
        {
            let mut runs = self.runs.write().await;
            if runs
                .get(&durable.run_id)
                .is_some_and(|run| run.execution_live)
            {
                return Err(invalid_resume("execution is already being resumed"));
            }
            runs.insert(durable.run_id.clone(), tracked);
        }
        let resume_request =
            || astra_services::session_context_coordinator::ResumedExecutionTurnRequest {
                user_id: &durable.user_id,
                session_id: &durable.session_id,
                run_id: &durable.run_id,
                expected_owner_generation: durable.run_generation,
                checkpoint_id: &checkpoint.checkpoint_id,
                source: &parked.context_authority,
                opening_hash,
                owner_pod_id: owner,
            };
        let mut acquired = coordinator.resume_execution_turn(resume_request()).await;
        if matches!(
            acquired,
            Err(astra_services::SessionContextCoordinatorError::Database {
                operation: "commit_execution_resume",
                ..
            })
        ) {
            // Resolve one unknown acknowledgement with the exact existing
            // receipt identity. Never issue a new generation/request to retry.
            acquired = coordinator.resume_execution_turn(resume_request()).await;
        }
        let proof = match acquired {
            Ok(proof) => proof,
            Err(error) => {
                let mut runs = self.runs.write().await;
                if runs
                    .get(&durable.run_id)
                    .is_some_and(|run| Arc::ptr_eq(&run.cancel_flag, &cancel))
                {
                    runs.remove(&durable.run_id);
                }
                return Err(resume_custody_error(error));
            }
        };
        // The immutable proof is the only source of the recovered state. The
        // preflight checkpoint is no longer used after committed custody.
        drop(parked);
        let generation = proof.run().run_generation;
        let mut canonical = CanonicalTurnAdmission {
            coordinator,
            authority: proof.receipt().authority.clone(),
            opening_hash: proof.run().opening_hash.clone(),
            prior_messages: Vec::new(),
            uncommitted_inputs: Vec::new(),
            recover_interrupted_inputs: false,
            omitted_inputs: false,
            _input_recovery_permit: None,
            authorized_session_ids: None,
            had_canonical_head: proof.receipt().authority.base_head.is_some(),
            weighted_permits: vec![weighted],
        };
        let mut heartbeat = None;
        let preparation = async {
            let confirmed = self
                .run_engine
                .confirm_execution_authority(
                    &durable.user_id,
                    &durable.session_id,
                    &durable.run_id,
                    generation,
                    &token,
                )
                .await
                .map_err(|error| {
                    invalid_resume(format!("execution authority is unavailable: {error}"))
                })?;
            let ExecutionAuthorityConfirmation::Confirmed(confirmed) = confirmed else {
                lease_lost.store(true, Ordering::Release);
                return Err(invalid_resume("execution authority was superseded"));
            };
            heartbeat = self.run_engine.start_owner_lease_heartbeat(
                durable.user_id.clone(),
                durable.session_id.clone(),
                durable.run_id.clone(),
                generation,
                confirmed,
                lease_lost.clone(),
                token.clone(),
            );
            if let Some(head) = canonical.authority.base_head.as_ref() {
                let materialized = canonical
                    .coordinator
                    .materialize(head)
                    .await
                    .map_err(|error| invalid_resume(error.to_string()))?;
                canonical.prior_messages = materialized.messages;
                canonical.authorized_session_ids = Some(materialized.authorized_session_ids);
            }
            self.prepare_resumed_execution(
                &proof,
                &canonical,
                principal,
                execution,
                applied.as_ref(),
                &cancel,
                &pause,
                &token,
                &lease_lost,
            )
            .await
        }
        .await;
        let mut execution = match preparation {
            Ok(prepared) => prepared,
            Err(error) => {
                let mut cleanup_error = None;
                if !lease_lost.load(Ordering::Acquire) {
                    // User cancellation has its own durable control owner.
                    // A cancelled preparation token is not evidence of it.
                    let unknown = |storage: String| {
                        tracing::warn!(%storage, "execution resume preparation could not confirm saved progress");
                        error_response_coded(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "The resume result could not be confirmed. Refresh the task status before trying again.",
                            "execution_resume_outcome_unknown",
                        )
                    };
                    cleanup_error = match self.run_engine.park_resumed_execution(&proof).await {
                        Ok(Some(_)) => None,
                        Ok(None) => {
                            Some(unknown("checkpoint parking was not confirmed".to_string()))
                        }
                        Err(storage) => Some(unknown(storage)),
                    };
                }
                let mut runs = self.runs.write().await;
                if runs
                    .get(&durable.run_id)
                    .is_some_and(|run| Arc::ptr_eq(&run.cancel_flag, &cancel))
                {
                    runs.remove(&durable.run_id);
                }
                return Err(cleanup_error.unwrap_or(error));
            }
        };
        execution.owner_lease_heartbeat = heartbeat;
        execution.canonical_turn = Some(canonical);
        self.launch_owned_background_execution(execution).await;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_resumed_execution(
        &self,
        proof: &astra_services::session_context_coordinator::ResumedExecutionTurn,
        canonical: &CanonicalTurnAdmission,
        principal: astra_services::auth::AuthPrincipal,
        execution: astra_services::models::AdmittedModelExecution,
        applied: Option<&astra_services::runs::RunModelApplied>,
        cancel: &Arc<AtomicBool>,
        pause: &Arc<AtomicBool>,
        token: &Arc<CancellationToken>,
        lease_lost: &Arc<AtomicBool>,
    ) -> Result<OwnedBackgroundExecution, (StatusCode, Json<ErrorResponse>)> {
        let run = proof.run();
        // Reuse the pre-claim admission material without extending its clock.
        let admission = run
            .original_admission_data()
            .map_err(|_| invalid_resume("invalid original admission"))?;
        let selection = ModelSelection {
            offering_id: execution.offering_id.clone(),
        };
        let catalog = Some(
            astra_services::models::AuthorizedModelCatalogReader::with_cache(
                self.model_service.clone(),
                self.auth_service.clone(),
                principal,
                self.model_catalog_cache.clone(),
            ),
        );
        let delegation_authority =
            crate::server::run::engine::durable_run_delegation_authority(run, &run.user_id)
                .map_err(invalid_resume)?;
        let interaction_mode =
            crate::server::run::engine::durable_run_effective_interaction_mode(run)
                .map_err(invalid_resume)?;
        let interactive: bool = admission_field(admission, "interactive_client")?;
        let mut controls = crate::server::run::engine::durable_run_generation_controls(run)
            .map_err(invalid_resume)?;
        if let Some(choice) = applied {
            controls.thinking = (&choice.reasoning).into();
            controls.preserve_thinking =
                controls.thinking != astra_turn_core::thinking_config::ThinkingConfig::ModelDefault;
        }
        let handoff = server_loop_host::RuntimeExecutionHandoff::from_adopted(proof)
            .map_err(|error| invalid_resume(error.message))?;
        let constraints = RequestConstraints::from_durable_run(
            run,
            &handoff.edge_profile,
            handoff.original_facts.delegated_model_requirements.clone(),
        )
        .map_err(invalid_resume)?;
        let (bindings, _) =
            crate::server::run::binding_resolution::durable_run_execution_contract(run)
                .map_err(invalid_resume)?;
        if let Some(astra_services::runs::DurableExecutionRestrictions::ModelOnly {
            execution_budget,
            execution_deadline_unix_ms,
            execution_work_deadline_unix_ms,
        }) = run
            .execution_restrictions()
            .map_err(|_| invalid_resume("invalid execution restrictions"))?
        {
            let original: ModelSelection = admission_field(admission, "model_selection")?;
            let limit = handoff.original_facts.agentic_turn_budget.hard_turn_limit;
            if selection != original
                || applied.is_some()
                || interactive
                || interaction_mode != RequestedTurnInteractionMode::Deny
                || bindings.workspace.kind != WorkspaceBindingKind::None
                || !handoff.preserves_model_only_scope(&constraints)
                || handoff.execution_deadline.is_none_or(|d| {
                    d.deadline_unix_ms > execution_deadline_unix_ms
                        || d.work_deadline_unix_ms > execution_work_deadline_unix_ms
                })
                || !matches!((limit,execution_budget.hard_turn_limit), (Some(current),Some(max)) if current.get() <= max as usize)
            {
                return Err(invalid_resume(
                    "model-only handoff exceeds the original grant",
                ));
            }
        }
        if let Some(discovery) = &handoff.authenticated_edge_discovery {
            PreparedRuntimeCapabilities::validate_edge_discovery_binding(
                discovery,
                &run.user_id,
                &bindings,
            )?;
        }
        let original_workspace = &bindings.workspace;
        let workspace = if original_workspace.kind == WorkspaceBindingKind::ServerSandbox {
            let store = self
                .workspace_record_store
                .as_ref()
                .ok_or_else(|| invalid_resume("the original workspace owner is unavailable"))?;
            let entry = store
                .load_workspace_record(&run.user_id, &run.session_id)
                .await
                .map_err(workspace_record_store_error)?
                .ok_or_else(|| invalid_resume("the original workspace record is missing"))?;
            let root = self
                .server_workspace_provider()?
                .resolve_existing(&entry.record)
                .map_err(server_workspace_provision_error)?;
            if original_workspace.cwd.as_deref() != root.to_str() {
                return Err(invalid_resume("the original workspace identity changed"));
            }
            root
        } else if original_workspace.kind == WorkspaceBindingKind::None {
            // Internal scratch does not acquire user-visible workspace authority.
            self.provision_server_workspace(&run.session_id)?
        } else {
            return Err(invalid_resume_with_message(
                "the original workspace needs its selected execution provider",
                "The computer used for this task must reconnect. Continue the conversation there once it is connected.",
            ));
        };
        if bindings.executor.kind != ExecutorBindingKind::ServerLocal
            || bindings.executor.transport != ToolTransportKind::ServerLocal
        {
            return Err(invalid_resume_with_message(
                "the original executor requires a live registered connection",
                "The computer used for this task must reconnect. Continue the conversation there once it is connected.",
            ));
        }
        let mut inherited =
            InheritedPermissions::new(if interaction_mode == RequestedTurnInteractionMode::Deny {
                PermissionMode::Deny
            } else {
                PermissionMode::Auto
            });
        inherited.allowed_tools = constraints.allowed_tools.clone();
        inherited.read_only_execution =
            bindings.workspace.authority == astra_runtime_env::WorkspaceAuthority::ReadOnly;
        let mut permissions = PermissionSyncContext::new(inherited);
        let hook_root =
            (bindings.workspace.kind != WorkspaceBindingKind::None).then(|| workspace.clone());
        let (tool_hooks, session_hooks) = hook_root
            .as_ref()
            .map(|root| crate::skills::hooks::load_all_hooks(root))
            .unwrap_or_default();
        let facts = LoopExecutionFacts::from_handoff(
            proof,
            StopHookState {
                workspace_root_hint: hook_root.map(|root| root.to_string_lossy().into_owned()),
                admitted_model_execution: Some(execution.clone()),
                ..Default::default()
            },
            tool_hooks,
            session_hooks,
            &mut permissions,
        )
        .map_err(|error| invalid_resume(error.message))?;
        let authorization = LoopEnvironmentAuthorization {
            agent_id: run.agent_id.clone().unwrap_or_else(|| "root-agent".into()),
            model_name: Some(execution.model_name.clone()),
            model_execution: Some(execution.clone()),
            model_catalog_reader: catalog.clone(),
            permissions,
            workspace_record: None,
            runtime_process_authorization: None,
            runtime_edge_dispatch_authorization: None,
            forward_headers: HashMap::new(),
            thinking: controls.thinking.clone(),
            interaction_mode,
        };
        let mut runtime = self
            .prepare_authorized_runtime_capabilities(
                &run.user_id,
                &[],
                &[],
                None,
                None,
                None,
                &constraints,
            )
            .await?;
        runtime
            .bind_server_skill_references(
                self.skill_service.as_ref(),
                &run.user_id,
                &constraints,
                handoff
                    .client_pipeline_skills
                    .iter()
                    .filter(|entry| entry.owner == astra_turn_types::SkillExecutionOwner::Server)
                    .map(|entry| entry.name.as_str()),
            )
            .await;
        // Reuse the original authenticated checkpoint facts, never model-visible
        // schemas. Existing dispatch admission rechecks the live registration.
        runtime.bind_edge_discovery(handoff.authenticated_edge_discovery.clone())?;
        self.validate_optional_tool_availability(&run.user_id, &constraints, Some(&bindings))
            .await?;
        let now_unix_ms = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| invalid_resume("execution clock is unavailable"))?
            .as_millis() as u64;
        let deadline = handoff
            .execution_deadline
            .map(|snapshot| {
                astra_services::runs::ExecutionDeadlineAuthority::from_snapshot_at(
                    snapshot,
                    now_unix_ms,
                )
            })
            .transpose()
            .map_err(invalid_resume)?;
        let mut host = self.build_authorized_host(
            &run.user_id,
            &run.session_id,
            &run.run_id,
            &authorization,
            &controls,
            false,
            deadline,
            false,
            admission_field(admission, "turn_intent_policy")?,
            admission_field(admission, "skill_auto_route_policy")?,
            astra_services::runs::run_requested_explain_analyze(run),
            interactive,
            handoff.edge_provider_tool_schemas.clone(),
            handoff.edge_profile.clone(),
            true,
            true,
            Some(&bindings),
            None,
            false,
            None,
        );
        if let Some(policy) = admission.get("model_routing_policy") {
            let policy = serde_json::from_value(policy.clone())
                .map_err(|_| invalid_resume("invalid original model routing policy"))?;
            // If no decision was saved, recovery conservatively retains the
            // strong model instead of guessing the original input features.
            host.configure_model_routing(
                policy,
                self.model_service.clone(),
                self.run_engine.clone(),
                false,
            );
        }
        host.restore_handoff_contracts(&handoff);
        let interaction_sink: Arc<dyn server_loop_host::HostInteractionSink> =
            Arc::new(DurableHostInteractionSink {
                repair: None,
                run_engine: self.run_engine.clone(),
                user_id: run.user_id.clone(),
                run_id: run.run_id.clone(),
                session_id: run.session_id.clone(),
                agent_id: run.agent_id.clone(),
                event_tx: None,
            });
        host.set_interaction_sink(interaction_sink.clone());
        // Preserve the restored permission owner for descendants; the assembler
        // takes ownership of the root context without recreating session decisions.
        let child_permissions = authorization.permissions.for_child(false);
        let environment = self.assemble_loop_environment(
            &run.user_id,
            authorization,
            &run.session_id,
            &run.run_id,
            Some(&bindings),
            Some(token.clone()),
            Some(lease_lost.clone()),
            Some(interaction_sink),
            &constraints,
            &EdgeContext::default(),
            Some(&handoff.edge_profile),
            &runtime,
            Some(run.run_generation),
            &facts.hooks,
        );
        let opening = run
            .opening
            .loaded()
            .map_err(invalid_resume)?
            .ok_or_else(|| invalid_resume("original Run opening is missing"))?;
        let trace_owner = opening
            .provider_run_owner()
            .map_err(|_| invalid_resume("invalid provider Run owner"))?;
        let opening_input = opening
            .input()
            .ok_or_else(|| invalid_resume("original user input is missing"))?;
        let mut state = Self::assemble_loop_state(environment, facts);
        if let Some(origins) = canonical.authorized_session_ids.as_ref() {
            host.set_private_reasoning_origins(origins.clone());
        }
        state.skills.client_pipeline_skills = handoff.client_pipeline_skills.clone();
        bind_execution_owner_generation(&mut state, run.run_generation);
        if let Some(cursor) = canonical
            .authority
            .base_head
            .as_ref()
            .map(|head| &head.cursor)
        {
            state.initialize_canonical_rewrite_proof(
                &canonical.prior_messages,
                &cursor.canonical_root_hash,
                cursor.compaction_generation,
            );
        } else if canonical.prior_messages.is_empty() {
            state.initialize_canonical_rewrite_proof(
                &canonical.prior_messages,
                &astra_turn_types::canonical_conversation_root(&canonical.prior_messages),
                0,
            );
        }
        host.restore_handoff_continuation(&mut state, &handoff, &canonical.prior_messages)
            .await
            .map_err(|error| invalid_resume(error.message))?;
        if proof.prior_unresolved_tool_calls() {
            state.push_volatile(
                crate::turn::agentic_loop::host::VolatileKind::BackgroundTaskNotification,
                PREVIOUS_TOOL_ADVISORY.to_owned(),
            );
        }
        host.bind_execution_handoff(
            self.execution_handoff_requested.clone(),
            self.run_engine.clone(),
            canonical.authority.clone(),
        );
        self.configure_host_approval_audit_context(
            &mut host,
            &run.user_id,
            &run.session_id,
            &run.run_id,
            state.session_turn,
        );
        let entry = self
            .server_agent_spawner_for_session(&run.user_id, &run.session_id)
            .await;
        self.configure_loop_state_runtime_controls(
            &mut state,
            cancel,
            pause,
            (**token).clone(),
            lease_lost.clone(),
        );
        let explain = astra_services::runs::run_requested_explain_analyze(run);
        configure_runtime_controllers(
            &self.matrixone,
            self.shared_pool.as_ref().filter(|_| explain),
            &mut state,
            &run.user_id,
            &run.session_id,
            self.trace_ingestion.as_ref().and_then(|sender| {
                sender.for_admitted_run(&run.user_id, trace_owner.as_ref(), explain)
            }),
            explain,
        )
        .await;
        let mut executor = self.build_root_runtime_tool_executor(
            workspace.clone(),
            &run.user_id,
            &run.session_id,
            &run.run_id,
            catalog.clone(),
            None,
            None,
            deadline,
            &state,
            &host,
            &runtime,
            None,
        );
        executor.set_provider_run_owner(trace_owner.clone());
        executor.set_execution_binding_snapshot(bindings.clone());
        host.set_execution_metadata(executor.binding_metadata());
        let _fanout = entry.spawner.fanout_parent(&run.run_id);
        // Resume actually reconstructs fan-in and must restore durable children
        // before attaching its parent scope. Fresh chat does not take this path.
        entry
            .spawner
            .reconcile_durable_agent_runs()
            .await
            .map_err(invalid_resume)?;
        let runtime_context = ServerSpawnRuntimeContext {
            permission_context: state
                .permission_context
                .clone()
                .ok_or_else(|| invalid_resume("resumed run has no permission context"))?,
            tool_executor: Arc::new(Default::default()),
            model_catalog_reader: catalog,
            parent_run_id: run.run_id.clone(),
            runtime_context_id: Uuid::new_v4().to_string(),
            publication_capability: entry.executor.publication_capability_for_run(&run.run_id),
            cancellation_binding_id: None,
            user_id: run.user_id.clone(),
            session_id: run.session_id.clone(),
            trace_context: server_trace_context(
                &run.user_id,
                &run.session_id,
                &run.run_id,
                state.session_turn,
            ),
            forward_headers: HashMap::new(),
            admitted_model_execution: Some(execution),
            interaction_mode,
            edge_tools: Arc::new(handoff.edge_provider_tool_schemas.clone()),
            mcp_bundle: runtime.mcp_bundle.clone(),
            request_constraints: constraints.clone(),
            execution_contract: Some((
                bindings.clone(),
                astra_turn_types::StopHookObligations {
                    declarations: state.hooks.declarations.clone(),
                    phase: state.hooks.phase,
                },
            )),
            execution_metadata: None,
            provider_run_owner: trace_owner,
            spawner: Arc::downgrade(&entry.spawner),
            pause_flag: Some(pause.clone()),
            cancel_token: Some(token.clone()),
            execution_owner_generation: Arc::new(ExecutionOwnerGenerationSink::preparing(
                run.run_generation,
            )),
            #[cfg(feature = "harness")]
            harness_sink: state.harness.sink.clone(),
        };
        runtime_context
            .execution_owner_generation
            .publish(run.run_generation);
        let agent_context = AgentToolContext {
            parent_delegation_authority: delegation_authority,
            fanout_admission: entry.spawner.fanout_parent(&run.run_id),
            question_correlations: state.messaging.question_correlations.clone(),
            delegation_model_admission: None,
            run_id: run.run_id.clone(),
            agent_id: state.self_agent_id.clone(),
            delegation_chain: Vec::new(),
            current_model: run.resolved_model_name.clone(),
            current_model_selection: Some(selection.clone()),
            parent_model_reasoning: Some(
                astra_turn_core::orchestration_spawn_tool::ParentModelReasoning {
                    selection,
                    resolved_model_name: run.resolved_model_name.clone(),
                    thinking: controls.thinking,
                },
            ),
            recursion_depth: 0,
            is_fork_child: false,
            working_dir: workspace.clone(),
            spawner: entry.spawner.clone(),
            inherited_permissions: child_permissions,
            enabled_tools: constraints.enabled_tools,
            active_skills: Vec::new(),
            live_event_sink: None,
            client_tool_delivery_tx: None,
            trace_context: Some(server_trace_context(
                &run.user_id,
                &run.session_id,
                &run.run_id,
                state.session_turn,
            )),
            execution_metadata: None,
            execution_deadline: deadline,
            workspace_mutation: crate::orchestration::WorkspaceMutationAuthority::default(),
            transcript_location: AgentTranscriptLocation::DurableServer,
        };
        let wiring = self
            .wire_authorized_server_dynamic_agent_tools(
                &entry,
                &mut executor,
                runtime_context,
                agent_context,
                None,
            )
            .await
            .map_err(invalid_resume)?;
        state.attach_active_work_registry(wiring.active_work_registry);
        self.install_background_interaction_gates(
            &mut executor,
            &run.user_id,
            &run.session_id,
            &run.run_id,
            state.session_turn,
            token.clone(),
            interactive,
            interaction_mode,
            None,
        )
        .await;
        wire_executor_into_state(executor, &mut state);
        if let Some(executor) = state.runtime_tool_executor.as_ref() {
            let _ = wiring
                .root_runtime_context_guard
                .tool_executor
                .set(Arc::downgrade(executor));
        }
        Ok(OwnedBackgroundExecution {
            manual_compaction: false,
            user_id: run.user_id.clone(),
            session_id: run.session_id.clone(),
            run_id: run.run_id.clone(),
            explain: admission
                .get("explain_analyze_requested")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            agent_id: run.agent_id.clone(),
            user_message: opening_input.into(),
            #[cfg(feature = "e2e-hooks")]
            test_post_loop_settlement_delay_ms: 0,
            host,
            loop_state: state,
            execution_owner_generation: run.run_generation,
            opening_control_tail: None,
            owner_lease_heartbeat: None,
            canonical_turn: None,
            root_runtime_context_guard: Some(wiring.root_runtime_context_guard),
            work_runtime_binding: None,
            tool_runtime_workspace: Some(workspace),
            cloud_workspace_record: None,
            cancel_flag: cancel.clone(),
            pause_flag: pause.clone(),
            llm_cancel_token: token.clone(),
            execution_lease_lost: lease_lost.clone(),
            descendant_spawner: entry.spawner.clone(),
            delivery: None,
        })
    }
}

#[cfg(test)]
mod response_tests {
    use super::*;

    #[test]
    fn unreadable_resume_progress_explains_how_to_continue() {
        let oversized =
            serde_json::to_string(&"x".repeat(astra_services::runs::MAX_RUN_CHECKPOINT_BYTES + 1))
                .unwrap();
        for body in ["{internal_checkpoint_field", oversized.as_str()] {
            let Err((status, Json(error))) = decode_resume_progress(body) else {
                panic!("invalid saved progress must not be resumed");
            };
            assert_eq!(status, StatusCode::CONFLICT);
            assert_eq!(
                error.error_code.as_deref(),
                Some("execution_resume_unavailable")
            );
            assert!(error.detail.contains("Continue the conversation"));
            assert!(!error.detail.contains("internal_checkpoint_field"));
            assert!(!error.detail.contains("check its current status"));
        }
    }

    #[test]
    fn resume_storage_errors_keep_recovery_actions_without_internal_details() {
        use astra_services::SessionContextCoordinatorError as Error;
        for (operation, code, action) in [
            (
                "commit_execution_resume",
                "execution_resume_outcome_unknown",
                "Refresh",
            ),
            (
                "load_current_checkpoint",
                "execution_resume_storage_unavailable",
                "try again",
            ),
        ] {
            let (status, Json(body)) = resume_custody_error(Error::Database {
                operation,
                source: sqlx::Error::Protocol("internal_checkpoint_field_and_query".into()),
            });
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body.error_code.as_deref(), Some(code));
            assert!(body.detail.contains(action));
            assert!(!body.detail.contains("internal_checkpoint_field_and_query"));
        }
        let (status, Json(body)) = invalid_resume("opening_hash and internal admission field");
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body.error_code.as_deref(),
            Some("execution_resume_unavailable")
        );
        assert!(!body.detail.contains("opening_hash"));
        assert!(!body.detail.contains("admission"));
        let (status, Json(body)) = resume_custody_error(Error::Unauthorized);
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body.error_code.as_deref(),
            Some("execution_resume_unauthorized")
        );
        let (_, Json(body)) =
            resume_custody_error(Error::NeedsRepair("current_checkpoint_hash".into()));
        assert!(!body.detail.contains("current_checkpoint_hash"));
        assert!(body.detail.contains("Continue the conversation"));
    }
}
