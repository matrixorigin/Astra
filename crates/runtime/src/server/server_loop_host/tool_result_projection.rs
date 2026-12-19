use super::{
    AgenticLoopState, CancellationToken, ServerAgenticLoopHost, Value, request_llm_cancel,
};
use crate::turn::wire_assembly::ArtifactRecoveryRoute;
use astra_services::SessionArtifactStore;
use astra_turn_core::{compression_types, tool_result_storage as storage};

// Never queue whole histories behind blocking storage work.
static PROJECTION_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// An unavailable projection leaves the existing wire-budget fallback in
/// charge. A cancelled caller cannot release a slot during immutable publish.
async fn bounded_projection<T: Send + 'static>(
    slots: &'static tokio::sync::Semaphore,
    project: impl FnOnce(&CancellationToken) -> Option<T> + Send + 'static,
) -> Option<T> {
    let Ok(permit) = slots.try_acquire() else {
        tracing::debug!("tool-result projection saturated, retaining the existing budget fallback");
        return None;
    };
    let stop = CancellationToken::new();
    let _cancel_on_drop = stop.clone().drop_guard();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        if stop.is_cancelled() {
            None
        } else {
            project(&stop)
        }
    })
    .await
    .ok()
    .flatten()
}

impl ServerAgenticLoopHost {
    /// Last resort for the disposable request only. Neither canonical history nor
    /// the journal is rewritten, including on storage failure or a failed refit.
    pub(super) async fn project_large_tool_results(
        &self,
        mut history: Vec<Value>,
        state: &AgenticLoopState,
        route: ArtifactRecoveryRoute,
        model_limit: usize,
    ) -> Result<Option<Vec<Value>>, astra_core::ClassifiedError> {
        let (Some(run), Some(executor)) = (
            state.current_run_id.as_deref(),
            state.runtime_tool_executor.as_deref(),
        ) else {
            return Ok(None);
        };
        if state.current_session_id.as_deref() != Some(self.session_id.as_str())
            || state.owner_user_id.as_deref() != Some(self.user_id.as_str())
            || executor.journal_user_id() != self.user_id
            || !self.artifact_reader_admitted(route)
        {
            return Ok(None);
        }
        let Ok(dir) = astra_services::OwnerScope::user(&self.user_id).and_then(|owner| {
            astra_services::local_session_artifact_store()
                .session_dir_for_owner(&owner, &self.session_id)
        }) else {
            return Ok(None);
        };
        let cancel = request_llm_cancel(&state.cancellation);
        let run = run.to_owned();
        let project = bounded_projection(&PROJECTION_SLOTS, move |stop| {
            if astra_turn_types::validate_canonical_tool_pairing(&history).is_err() {
                return None;
            }
            project_results(&mut history, &dir, &run, model_limit, stop).then_some(history)
        });
        tokio::select! {
            biased;
            _ = crate::turn::llm::client::wait_llm_cancel(cancel) => {}
            projected = project => if !cancel.is_triggered() { return Ok(projected); }
        }
        Err(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::Cancelled,
            "Execution cancelled during tool-result projection",
        ))
    }
}

fn project_results(
    history: &mut [Value],
    dir: &std::path::Path,
    run: &str,
    model_limit: usize,
    stop: &CancellationToken,
) -> bool {
    let referenced = compression_types::duplicate_output_referenced_targets(history);
    let candidates: Vec<_> = compression_types::unique_tool_observations(history)
        .into_values()
        .filter_map(|(index, call)| {
            let name = astra_turn_core::tool::args::shape::tool_call_name(call)?;
            Some((index, name.to_owned()))
        })
        .collect();
    let mut changed = false;
    // Ignore small receipts. A narrower model should not have to fit the
    // same absolute inline cap as a large-window model.
    let threshold = (model_limit / 8).clamp(512, 4096);
    for (index, name) in candidates {
        if stop.is_cancelled() {
            return false;
        }
        let message = &mut history[index];
        let Some(body) = message["content"].as_str() else {
            continue;
        };
        // A memory bulk-selection grant covers exactly the displayed rows;
        // a disposable request cannot retire or narrow that durable grant.
        if name == "memory"
            || message[storage::TOOL_RESULT_TOOL_NAME_FIELD] == "memory"
            || referenced[index]
            || message["_synthetic"] == true
            || storage::tool_result_run_id(message) != Some(run)
            || compression_types::duplicate_output_reference(message).is_some()
            || storage::parse_tool_result_artifact_projection(body).is_some()
            || storage::check_tool_document_size(body.len()).is_err()
        {
            continue;
        }
        let tokens = crate::prompts::estimate_str_tokens(body);
        if tokens <= threshold {
            continue;
        }
        let preview =
            astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars(body, 512);
        if stop.is_cancelled() {
            return false;
        }
        let Some(stored) = storage::project_tool_result_for_request(dir, message, &name, &preview)
        else {
            continue;
        };
        if stored.replacement.len() < body.len()
            && crate::prompts::estimate_str_tokens(&stored.replacement) < tokens
            && storage::mark_tool_result_artifact_descriptor(message, Some(&stored.descriptor))
                .is_ok()
        {
            // Preserve tool-call identity and the execution/error advisories
            // that the provider adapter appends independently of the body.
            message["content"] = Value::String(stored.replacement);
            changed = true;
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn saturated_projection_does_not_queue_and_cancellation_keeps_the_slot() {
        static SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(bounded_projection(&SLOT, move |stop| {
            started.send(stop.clone()).unwrap();
            let _ = wait.recv();
            Some(())
        }));
        let stop = ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(stop.is_cancelled());
        assert_eq!(SLOT.available_permits(), 0);
        let rejected = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            bounded_projection(&SLOT, |_| Some(1)),
        )
        .await
        .unwrap();
        assert!(rejected.is_none());
        release.send(()).unwrap();
        drop(SLOT.acquire().await.unwrap());
        assert_eq!(bounded_projection(&SLOT, |_| Some(2)).await, Some(2));
    }
}
