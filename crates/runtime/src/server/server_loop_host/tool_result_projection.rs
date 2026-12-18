use super::{AgenticLoopState, ServerAgenticLoopHost, Value};
use crate::turn::wire_assembly::ArtifactRecoveryRoute;
use astra_services::SessionArtifactStore;
use astra_turn_core::{compression_types, tool_result_storage as storage};

impl ServerAgenticLoopHost {
    /// Last resort for the disposable request only. Neither canonical history nor
    /// the journal is rewritten, including on storage failure or a failed refit.
    pub(super) fn project_large_tool_results(
        &self,
        history: &mut [Value],
        state: &AgenticLoopState,
        route: ArtifactRecoveryRoute,
        model_limit: usize,
    ) -> bool {
        let (Some(run), Some(executor)) = (
            state.current_run_id.as_deref(),
            state.runtime_tool_executor.as_deref(),
        ) else {
            return false;
        };
        if state.current_session_id.as_deref() != Some(self.session_id.as_str())
            || state.owner_user_id.as_deref() != Some(self.user_id.as_str())
            || executor.journal_user_id() != self.user_id
            || !self.artifact_reader_admitted(route)
            || astra_turn_types::validate_canonical_tool_pairing(history).is_err()
        {
            return false;
        }
        let Ok(dir) = astra_services::OwnerScope::user(&self.user_id).and_then(|owner| {
            astra_services::local_session_artifact_store()
                .session_dir_for_owner(&owner, &self.session_id)
        }) else {
            return false;
        };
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
            let message = &mut history[index];
            let (Some(id), Some(body)) = (
                message["tool_call_id"].as_str(),
                message["content"].as_str(),
            ) else {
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
                || (message
                    .get(storage::TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD)
                    .is_some()
                    && !compression_types::artifact_result_matches_body(message))
            {
                continue;
            }
            let tokens = crate::prompts::estimate_str_tokens(body);
            if tokens <= threshold {
                continue;
            }
            let preview = astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars(
                body, 512,
            );
            let Ok(stored) = storage::persist_tool_document_with_descriptor(
                &dir,
                run,
                id,
                &name,
                body,
                astra_services::session_journal::ToolResultDocumentKind::Result,
                Some(&preview),
            ) else {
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
}
