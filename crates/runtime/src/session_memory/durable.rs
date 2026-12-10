//! Durable adapters around the existing extraction and governance algorithms.
//! The journal checkpoints provider work; it does not introduce a second
//! memory schema, authority resolver, extractor or governance sequence.

use crate::turn::cloud::memoria_compact::{
    HttpMemoriaPort, IdempotentStoreError, encode_episode_memory, encode_scene_memory,
    idempotent_memory_id,
};
use astra_memoria::{MemoriaMemory, MemoriaOperationError, MemoriaPort, ReflectSummary};
use astra_services::session_memory_lifecycle::{
    SessionMemoryLifecycleStore, SessionMemoryWork, SessionMemoryWorkClaim,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct FinalizationPlan {
    pub fingerprint: Option<String>,
    pub owner: String,
    pub facts: astra_turn_types::session_facts::SessionFacts,
    pub memories: Vec<MemoriaMemory>,
}

#[derive(Clone)]
pub(crate) struct DurableMemoriaPort {
    pub inner: Arc<dyn MemoriaPort>,
    pub store: SessionMemoryLifecycleStore,
    pub claim: SessionMemoryWorkClaim,
}

impl DurableMemoriaPort {
    async fn transport(&self, write: bool) -> Result<(HttpMemoriaPort, String), String> {
        let transport = self
            .inner
            .resolve_tool_transport(write)
            .await?
            .ok_or("durable memory work requires an owner-bound HTTP provider")?;
        let owner = transport.owner_user_id.clone();
        Ok((
            HttpMemoriaPort::from_transport(transport).for_durable_session(),
            owner,
        ))
    }

    pub async fn read_extraction_source(
        &self,
    ) -> Result<
        (
            SessionMemoryWork,
            Option<super::runner::SessionMemorySnapshot>,
        ),
        String,
    > {
        let (work, memories) = self
            .capture_extraction_inventory(super::runner::MAX_SESSION_WORKING_MEMORIES)
            .await?;
        let snapshot =
            super::runner::select_latest_session_memory_snapshot(&memories, &self.claim.session_id)
                .map(|(_, snapshot)| snapshot);
        Ok((work, snapshot))
    }

    async fn capture_extraction_inventory(
        &self,
        max_memories: usize,
    ) -> Result<(SessionMemoryWork, Vec<MemoriaMemory>), String> {
        let (client, owner) = self.transport(false).await?;
        let memories = client
            .retrieve_scoped_inventory(&self.claim.session_id, max_memories, &["working"])
            .await
            .map_err(|error| error.to_string())?;
        let source =
            super::runner::select_latest_session_memory_snapshot(&memories, &self.claim.session_id);
        if let (Some(prepared), Some((memory, _))) =
            (self.claim.work.prepared_working.as_ref(), source.as_ref())
        {
            let key = prepared.get("key").and_then(Value::as_str);
            let confirmed = key
                .and_then(|key| self.claim.work.receipts.get(key))
                .is_some_and(|id| {
                    id == &memory.memory_id
                        && self.claim.work.working_memory_id.as_ref() == Some(id)
                });
            // If the write response was lost, the new record alone does not
            // prove that its source survived unchanged while the write ran.
            // A confirmed receipt may already have cleaned up that source.
            let source_unchanged = confirmed || {
                let recorded = self
                    .claim
                    .work
                    .active_request
                    .as_ref()
                    .and_then(|request| request.pointer("/canonical/source_fingerprint"))
                    .and_then(Value::as_str);
                let previous = super::runner::select_latest_session_memory_snapshot_from(
                    memories
                        .iter()
                        .filter(|candidate| candidate.memory_id != memory.memory_id),
                    &self.claim.session_id,
                );
                let previous_fingerprint =
                    previous.as_ref().map_or_else(String::new, |(memory, _)| {
                        astra_services::session_memory_lifecycle::memory_snapshot_fingerprint(
                            &memory.memory_id,
                            &memory.content,
                        )
                    });
                let ambiguous = previous.as_ref().is_some_and(|(original, snapshot)| {
                    memories.iter().any(|candidate| {
                        candidate.memory_id != memory.memory_id
                            && candidate.memory_id != original.memory_id
                            && super::runner::decode_session_memory_snapshot(
                                &candidate.content,
                                &self.claim.session_id,
                            )
                            .is_some_and(|other| other.updated_turn >= snapshot.updated_turn)
                    })
                });
                !ambiguous && recorded == Some(previous_fingerprint.as_str())
            };
            if prepared.get("owner").and_then(Value::as_str) == Some(owner.as_str())
                && prepared.get("content").and_then(Value::as_str) == Some(memory.content.as_str())
                && let Some(key) = key
                && memory.memory_id == idempotent_memory_id(&owner, key)?
                && source_unchanged
            {
                // A missing response is reconciled from the exact owner-bound
                // record; never recreate it merely to recover its receipt.
                let prepared = prepared.clone();
                let key = key.to_owned();
                let id = memory.memory_id.clone();
                let work = self
                    .store
                    .with_fenced_state(
                        &self.claim.user_id,
                        &self.claim.session_id,
                        Some(&self.claim.token),
                        false,
                        move |work| {
                            Box::pin(async move {
                                if work.prepared_working.as_ref() != Some(&prepared) {
                                    return Err("working write checkpoint was superseded".into());
                                }
                                work.receipts.insert(key, id.clone());
                                work.working_memory_id = Some(id);
                                work.extraction_issue = None;
                                Ok(work.clone())
                            })
                        },
                    )
                    .await?;
                return Ok((work, memories));
            }
        }
        // A complete inventory can show that this frozen payload is not
        // currently present. If its source changed, a newer generation may
        // proceed without replaying it. The backend may still complete an
        // in-flight request after this read.
        let missing_prepared_key = self
            .claim
            .work
            .prepared_working
            .as_ref()
            .and_then(|prepared| {
                let key = prepared.get("key")?.as_str()?;
                if prepared.get("owner")?.as_str()? != owner {
                    return None;
                }
                let id = idempotent_memory_id(&owner, key).ok()?;
                let content = prepared.get("content")?.as_str()?;
                (!memories
                    .iter()
                    .any(|memory| memory.memory_id == id || memory.content == content))
                .then(|| key.to_owned())
            });
        let fingerprint = source.as_ref().map_or_else(String::new, |(memory, _)| {
            astra_services::session_memory_lifecycle::memory_snapshot_fingerprint(
                &memory.memory_id,
                &memory.content,
            )
        });
        let work = self
            .store
            .capture_extraction_source(
                &self.claim,
                fingerprint,
                source.as_ref().map(|(memory, _)| memory.memory_id.clone()),
                missing_prepared_key,
            )
            .await?;
        Ok((work, memories))
    }

    pub async fn prepare_plan(&self) -> Result<FinalizationPlan, String> {
        // The recovery owner gates writes separately. Both a new inventory and
        // a retained plan contain memory content and need fresh read authority.
        let (client, owner) = self.transport(false).await?;
        let checked_owner = owner.clone();
        let previous = self
            .store
            .inspect_fenced_state(
                &self.claim.user_id,
                &self.claim.session_id,
                &self.claim.token,
                true,
                move |work| {
                    Box::pin(async move {
                        ensure_settled(work)?;
                        if let Some(plan) = work.plan.clone() {
                            let plan: FinalizationPlan =
                                serde_json::from_value(plan).map_err(|error| error.to_string())?;
                            if plan.owner != checked_owner {
                                return Err(
                                    "session memory authority changed during finalization".into()
                                );
                            }
                            return Ok((Some(plan), work.completed_fingerprint.clone()));
                        }
                        Ok((None, work.completed_fingerprint.clone()))
                    })
                },
            )
            .await?;
        if let (Some(plan), _) = previous {
            return Ok(plan);
        }
        let generation = previous.1;
        // Optional backend reads never hold the Session admission fence.
        let memories = tokio::time::timeout(
            Duration::from_secs(10),
            client.retrieve_scoped_inventory(
                &self.claim.session_id,
                super::runner::MAX_SESSION_WORKING_MEMORIES,
                &["working"],
            ),
        )
        .await
        .map_err(|_| "finalization snapshot deadline exceeded")?
        .map_err(|error| error.to_string())?;
        self.store
            .with_fenced_state(
                &self.claim.user_id,
                &self.claim.session_id,
                Some(&self.claim.token),
                true,
                move |work| {
                    Box::pin(async move {
                        ensure_settled(work)?;
                        if work.completed_fingerprint != generation {
                            return Err("finalization snapshot generation changed during retrieval".into());
                        }
                        if work.working_memory_id.as_ref().is_some_and(|id| {
                            !memories.iter().any(|memory| &memory.memory_id == id)
                        }) {
                            if !work.consolidation_complete {
                                return Err("final working receipt is not reconciled; retain working memory".into());
                            }
                            // A previously consolidated resumable snapshot can expire.
                            work.working_memory_id = None;
                        }
                        if work.latest_turn.is_none() && !memories.is_empty() {
                            return Err("final extraction freshness is unknown; retain working memory until a canonical turn settles".into());
                        }
                        let facts = work.latest_facts.as_ref()
                            .map(|facts| serde_json::from_value(facts.clone()))
                            .transpose()
                            .map_err(|error| error.to_string())?
                            .unwrap_or_default();
                        let plan = FinalizationPlan {
                            fingerprint: work.completed_fingerprint.clone(), owner, facts, memories,
                        };
                        work.plan = Some(serde_json::to_value(&plan).map_err(|error| error.to_string())?);
                        Ok(plan)
                    })
                },
            )
            .await
    }

    async fn write(
        &self,
        stage: &str,
        content: &str,
        memory_type: &str,
        tier: &str,
    ) -> Result<String, String> {
        let (client, owner) = self.transport(true).await?;
        let stage = stage.to_owned();
        let content = content.to_owned();
        let memory_type = memory_type.to_owned();
        let tier = tier.to_owned();
        let session = self.claim.session_id.clone();
        let expected_active = self.claim.work.active_fingerprint.clone();
        let key_session = session.clone();
        let (prepared, cached, newly_prepared) = self
            .store
            .with_fenced_state(
                &self.claim.user_id,
                &self.claim.session_id,
                Some(&self.claim.token),
                stage != "working",
                move |work| {
                    Box::pin(async move {
                        let generation = if stage == "working" {
                            if work.active_request.is_none()
                                || work.active_fingerprint != expected_active
                            {
                                return Err("extraction generation was superseded".into());
                            }
                            work.active_fingerprint.clone()
                        } else {
                            ensure_current_plan(work, &owner)?;
                            work.completed_fingerprint.clone()
                        };
                        let identity = json!([key_session, generation, stage, content]);
                        let key = format!(
                            "astra.memory.v1:{:x}",
                            Sha256::digest(
                                serde_json::to_vec(&identity).map_err(|error| error.to_string())?
                            )
                        );
                        let prepared = json!({
                            "owner": owner, "key": key, "content": content,
                            "memory_type": memory_type, "tier": tier,
                        });
                        let mut newly_prepared = false;
                        if stage == "working" {
                            if let Some(existing) = work.prepared_working.as_ref() {
                                if existing != &prepared {
                                    return Err(
                                        "uncertain working write must replay its frozen payload"
                                            .into(),
                                    );
                                }
                            } else {
                                work.prepared_working = Some(prepared.clone());
                                newly_prepared = true;
                            }
                        }
                        let cached = work.receipts.get(&key).cloned();
                        Ok((prepared, cached, newly_prepared))
                    })
                },
            )
            .await?;
        let prepared_owner = prepared["owner"]
            .as_str()
            .ok_or("missing prepared owner")?
            .to_string();
        let key = prepared["key"]
            .as_str()
            .ok_or("missing prepared key")?
            .to_string();
        let is_working = prepared["memory_type"] == "working";
        if let Some(id) = cached {
            return Ok(id);
        }
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            client.store_idempotent(
                prepared["content"]
                    .as_str()
                    .ok_or("missing prepared content")?,
                prepared["memory_type"]
                    .as_str()
                    .ok_or("missing prepared memory type")?,
                &self.claim.session_id,
                prepared["tier"].as_str().ok_or("missing prepared tier")?,
                &key,
            ),
        )
        .await;
        let id = match result {
            Ok(Ok(id)) => id,
            Ok(Err(
                IdempotentStoreError::Unsupported(error)
                | IdempotentStoreError::NotDispatched(error),
            )) if is_working && newly_prepared => {
                // A missing endpoint or failed connection proves that this
                // first attempt did not reach the write handler. An older
                // uncertain attempt must remain frozen.
                let rejected = prepared.clone();
                self.store
                    .with_fenced_state(
                        &self.claim.user_id,
                        &self.claim.session_id,
                        Some(&self.claim.token),
                        false,
                        move |work| {
                            Box::pin(async move {
                                if work.prepared_working.as_ref() != Some(&rejected) {
                                    return Err("working write checkpoint was superseded".into());
                                }
                                let key = rejected["key"].as_str().ok_or("missing prepared key")?;
                                if work.receipts.contains_key(key) {
                                    return Err("working write already has a receipt".into());
                                }
                                work.prepared_working = None;
                                Ok(())
                            })
                        },
                    )
                    .await?;
                return Err(error);
            }
            Ok(Err(error)) => return Err(error.to_string()),
            Err(_) => return Err("durable memory write deadline exceeded".into()),
        };
        self.store
            .with_fenced_state(
                &self.claim.user_id,
                &self.claim.session_id,
                Some(&self.claim.token),
                false,
                move |work| {
                    Box::pin(async move {
                        if !is_working {
                            ensure_current_plan(work, &prepared_owner)?;
                        } else if work.prepared_working.as_ref() != Some(&prepared) {
                            return Err("working write checkpoint was superseded".into());
                        }
                        work.receipts.insert(key, id.clone());
                        if is_working {
                            work.working_memory_id = Some(id.clone());
                        }
                        Ok(id)
                    })
                },
            )
            .await
    }

    pub async fn replay_prepared_working(&self, prepared: &Value) -> Result<(), String> {
        self.write(
            "working",
            prepared["content"]
                .as_str()
                .ok_or("missing replay content")?,
            "working",
            "T3",
        )
        .await?;
        Ok(())
    }

    pub async fn finish_governance(
        &self,
        report: &crate::turn::cloud::session_end_governance::SessionEndReport,
    ) -> Result<(), String> {
        let optional_complete = report.consolidation_complete()
            && !report.reflection_failed
            && report.scene_persist_failures == 0;
        let report = serde_json::to_value(report).map_err(|error| error.to_string())?;
        self.store
            .finish_claim(&self.claim, true, optional_complete, move |work| {
                Box::pin(async move {
                    ensure_settled(work)?;
                    work.optional_complete = optional_complete && work.consolidation_complete;
                    work.last_report = Some(report);
                    Ok(())
                })
            })
            .await
    }
}

fn ensure_settled(work: &SessionMemoryWork) -> Result<(), String> {
    if work.extraction_pending() || work.completed_turn.unwrap_or(0) < work.canonical_turn {
        return Err("final extraction generation has not settled".into());
    }
    if !work.finalize_requested {
        return Err("session memory finalization was superseded by a follow-up turn".into());
    }
    Ok(())
}

fn ensure_current_plan(work: &SessionMemoryWork, owner: &str) -> Result<FinalizationPlan, String> {
    ensure_settled(work)?;
    let plan: FinalizationPlan =
        serde_json::from_value(work.plan.clone().ok_or("missing finalization plan")?)
            .map_err(|error| error.to_string())?;
    if plan.fingerprint != work.latest_fingerprint || plan.owner != owner {
        return Err("session memory finalization scope was superseded".into());
    }
    Ok(plan)
}

#[async_trait::async_trait]
impl MemoriaPort for DurableMemoriaPort {
    async fn admits_operation(&self, write: bool) -> Result<bool, String> {
        if self.inner.admits_operation(write).await? {
            Ok(true)
        } else {
            Err("durable memory maintenance awaits current consent".into())
        }
    }

    async fn retrieve_ext(
        &self,
        query: &str,
        session_id: Option<&str>,
        top_k: usize,
        strict: bool,
    ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError> {
        let (client, owner) = self.transport(false).await?;
        if let Some(plan) = self.claim.work.plan.clone() {
            let plan: FinalizationPlan =
                serde_json::from_value(plan).map_err(|error| error.to_string())?;
            if plan.owner != owner || session_id != Some(self.claim.session_id.as_str()) || !strict
            {
                return Err("memory_scope_violation: invalid frozen finalization scope".into());
            }
            let mut memories = plan.memories;
            if let Some(receipt) = self.claim.work.working_memory_id.as_deref() {
                memories.retain(|memory| {
                    super::runner::decode_session_memory_snapshot(
                        &memory.content,
                        &self.claim.session_id,
                    )
                    .is_none()
                        || memory.memory_id == receipt
                });
            }
            memories.sort_by_key(|memory| {
                std::cmp::Reverse(
                    super::runner::decode_session_memory_snapshot(
                        &memory.content,
                        &self.claim.session_id,
                    )
                    .map(|snapshot| snapshot.updated_turn)
                    .unwrap_or(0),
                )
            });
            return Ok(memories.into_iter().take(top_k).collect());
        }
        client.retrieve_ext(query, session_id, top_k, strict).await
    }

    async fn retrieve_scoped_typed(
        &self,
        query: &str,
        session_id: &str,
        top_k: usize,
        memory_types: &[&str],
    ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError> {
        if self.claim.work.plan.is_some() {
            let mut memories = self
                .retrieve_ext(query, Some(session_id), top_k, true)
                .await?;
            memories.retain(|memory| memory_types.contains(&memory.memory_type.as_str()));
            return Ok(memories);
        }
        self.transport(false)
            .await?
            .0
            .retrieve_scoped_typed(query, session_id, top_k, memory_types)
            .await
    }

    async fn retrieve_scoped_inventory(
        &self,
        session_id: &str,
        max_memories: usize,
        memory_types: &[&str],
    ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError> {
        if session_id != self.claim.session_id || memory_types != ["working"] {
            return Err("memory_scope_violation: invalid extraction inventory scope".into());
        }
        self.capture_extraction_inventory(max_memories)
            .await
            .map(|(_, memories)| memories)
            .map_err(Into::into)
    }

    async fn store(
        &self,
        content: &str,
        memory_type: &str,
        session_id: Option<&str>,
        tier: Option<&str>,
    ) -> Result<String, String> {
        if memory_type != "working"
            || session_id != Some(self.claim.session_id.as_str())
            || tier != Some("T3")
        {
            return Err("durable extraction requires its exact working-memory scope".into());
        }
        self.write("working", content, memory_type, "T3").await
    }

    async fn store_episode(&self, session_id: &str, overview: &str) -> Result<String, String> {
        if session_id != self.claim.session_id {
            return Err("episode session scope mismatch".into());
        }
        if self.claim.work.consolidation_complete
            && let Some(id) = self
                .claim
                .work
                .last_report
                .as_ref()
                .and_then(|report| report.get("episode_memory_id"))
                .and_then(Value::as_str)
        {
            let id = id.to_owned();
            let (_, owner) = self.transport(true).await?;
            return self
                .store
                .inspect_fenced_state(
                    &self.claim.user_id,
                    session_id,
                    &self.claim.token,
                    true,
                    move |work| {
                        Box::pin(async move {
                            ensure_current_plan(work, &owner)?;
                            if !work.consolidation_complete
                                || work
                                    .last_report
                                    .as_ref()
                                    .and_then(|report| report.get("episode_memory_id"))
                                    .and_then(Value::as_str)
                                    != Some(id.as_str())
                            {
                                return Err("completed episode was superseded".into());
                            }
                            astra_memoria::validate_memory_id(&id)?;
                            Ok(id)
                        })
                    },
                )
                .await;
        }
        self.write(
            "episode",
            &encode_episode_memory(session_id, overview),
            "episodic",
            "T3",
        )
        .await
    }

    async fn store_scene(
        &self,
        session_id: &str,
        signal: &str,
        summary: &str,
    ) -> Result<String, String> {
        if session_id != self.claim.session_id {
            return Err("scene session scope mismatch".into());
        }
        self.write(
            "scene",
            &encode_scene_memory(signal, summary),
            "semantic",
            "T4",
        )
        .await
    }

    async fn purge_working(&self, session_id: &str) -> Result<u64, String> {
        if session_id != self.claim.session_id {
            return Err("purge session scope mismatch".into());
        }
        let plan: FinalizationPlan =
            serde_json::from_value(self.claim.work.plan.clone().ok_or("missing purge plan")?)
                .map_err(|error| error.to_string())?;
        let mut count = 0;
        for memory in &plan.memories {
            let (client, owner) = self.transport(true).await?;
            let id = memory.memory_id.clone();
            let purged = self
                .store
                .with_fenced_state(
                    &self.claim.user_id,
                    session_id,
                    Some(&self.claim.token),
                    true,
                    move |work| {
                        Box::pin(async move {
                            ensure_current_plan(work, &owner)?;
                            if !work.session_closed {
                                // A resumable Session must retain its working
                                // memory without holding admission on HTTP cleanup.
                                work.consolidation_complete = true;
                                return Ok(None);
                            }
                            if work.purged_ids.contains(&id) {
                                return Ok(Some(false));
                            }
                            tokio::time::timeout(
                                Duration::from_secs(3),
                                client.delete_confirmed_or_absent(&id),
                            )
                            .await
                            .map_err(|_| "durable working purge deadline exceeded")??;
                            work.purged_ids.insert(id);
                            Ok(Some(true))
                        })
                    },
                )
                .await?;
            let Some(purged) = purged else {
                return Ok(count);
            };
            count += u64::from(purged);
        }
        let owner = plan.owner;
        self.store
            .with_fenced_state(
                &self.claim.user_id,
                session_id,
                Some(&self.claim.token),
                true,
                move |work| {
                    Box::pin(async move {
                        ensure_current_plan(work, &owner)?;
                        work.consolidation_complete = true;
                        Ok(())
                    })
                },
            )
            .await?;
        Ok(count)
    }

    async fn delete(&self, memory_id: &str) -> Result<(), String> {
        let (client, _) = self.transport(true).await?;
        let id = memory_id.to_string();
        let checked = id.clone();
        self.store
            .inspect_fenced_state(
                &self.claim.user_id,
                &self.claim.session_id,
                &self.claim.token,
                false,
                move |work| {
                    Box::pin(async move {
                        if work.working_memory_id.as_deref() == Some(checked.as_str()) {
                            return Err("cannot delete the current working snapshot".into());
                        }
                        Ok(())
                    })
                },
            )
            .await?;
        tokio::time::timeout(
            Duration::from_secs(1),
            client.delete_confirmed_or_absent(&id),
        )
        .await
        .map_err(|_| "stale snapshot cleanup deadline exceeded")?
    }

    async fn reflect_session(
        &self,
        session_id: &str,
        force: bool,
    ) -> Result<ReflectSummary, String> {
        if session_id != self.claim.session_id {
            return Err("reflection session scope mismatch".into());
        }
        // Reflection returns candidate content as well as creating memories.
        let transport = self
            .inner
            .resolve_read_write_transport()
            .await?
            .ok_or("reflection requires a read/write memory transport")?;
        let owner = transport.owner_user_id.clone();
        let client = HttpMemoriaPort::from_transport(transport).for_durable_session();
        let checked_owner = owner.clone();
        let cached = self
            .store
            .inspect_fenced_state(
                &self.claim.user_id,
                session_id,
                &self.claim.token,
                false,
                move |work| {
                    Box::pin(async move {
                        ensure_current_plan(work, &checked_owner)?;
                        Ok(work.reflection.clone())
                    })
                },
            )
            .await?;
        if let Some(reflection) = cached {
            return serde_json::from_value(reflection).map_err(|error| error.to_string());
        }
        let reflection = tokio::time::timeout(
            Duration::from_secs(10),
            client.reflect_session(session_id, force),
        )
        .await
        .map_err(|_| "durable reflection deadline exceeded")??;
        let result = reflection.clone();
        self.store
            .with_fenced_state(
                &self.claim.user_id,
                session_id,
                Some(&self.claim.token),
                false,
                move |work| {
                    Box::pin(async move {
                        ensure_current_plan(work, &owner)?;
                        work.reflection = Some(
                            serde_json::to_value(&reflection).map_err(|error| error.to_string())?,
                        );
                        Ok(())
                    })
                },
            )
            .await?;
        Ok(result)
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
mod tests;
