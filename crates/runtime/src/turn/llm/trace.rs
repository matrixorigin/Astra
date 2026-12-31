//! Shared projection of logical agent-loop model requests and their transport attempts.
use super::client::{LlmCallResult, ProviderAttemptObservation};

pub(crate) fn qualified_usage(
    facts: &[ProviderAttemptObservation],
) -> Option<astra_turn_types::CanonicalTokenUsage> {
    facts
        .iter()
        .filter_map(|fact| fact.qualified_usage)
        .reduce(|left, right| {
            left.checked_add(right).unwrap_or_else(|_| {
                astra_turn_types::CanonicalTokenUsage::new(None, None, None, None)
                    .expect("unknown usage is valid")
            })
        })
}

/// The trace record of one logical model request, read once after its call
/// stopped. Reasoning text is never recorded.
pub(crate) struct ModelInvocation<'a> {
    pub site: astra_services::session_journal::ModelCallSite,
    pub operation_id: &'a str,
    pub logical_attempt: u32,
    pub purpose: astra_turn_types::InferencePurpose,
    pub model: &'a str,
    pub provider: &'a str,
    pub capture_bodies: bool,
    pub ttft_ms: Option<u64>,
    pub duration_ms: u64,
    pub ended_at: chrono::DateTime<chrono::Utc>,
}

impl ModelInvocation<'_> {
    pub(crate) fn record(
        self,
        result: &Result<LlmCallResult, astra_core::ClassifiedError>,
        attempts: &[ProviderAttemptObservation],
        usage: Option<astra_turn_types::CanonicalTokenUsage>,
    ) -> astra_services::event_ingestion::ModelInvocationRecord {
        use astra_services::event_ingestion::{ModelAttemptDetail, ModelCallStatus, ModelUsage};
        let (status, error) = match result {
            Ok(_) => (ModelCallStatus::Succeeded, None),
            Err(error) if error.kind == astra_core::ErrorKind::Cancelled => {
                (ModelCallStatus::Cancelled, Some(error))
            }
            Err(error) => (ModelCallStatus::Failed, Some(error)),
        };
        let output = result.as_ref().ok();
        let capture_bodies = self.capture_bodies;
        let attempts = attempts
            .iter()
            .map(|attempt| ModelAttemptDetail {
                attempt_index: attempt.request.attempt,
                http_status: attempt.http_status,
                upstream_request_id: attempt.upstream_request_id.clone(),
                request_id: attempt.request.request_id.clone(),
                protocol: attempt.request.protocol.as_str().into(),
                request_hash: attempt.request.request_hash.clone(),
                wire_bytes: attempt.request.provider_wire_bytes,
                dispatch_started: attempt.dispatch_started,
                status: attempt
                    .terminal
                    .as_ref()
                    .map(|terminal| terminal.status.as_str().into()),
                error_kind: attempt
                    .terminal
                    .as_ref()
                    .and_then(|terminal| terminal.error_kind.clone()),
                error_message: attempt
                    .terminal
                    .as_ref()
                    .filter(|_| capture_bodies)
                    .and_then(|terminal| terminal.error_message.clone()),
                usage: ModelUsage::from_canonical(attempt.qualified_usage),
                provider_response_id: attempt
                    .terminal
                    .as_ref()
                    .and_then(|terminal| terminal.provider_response_id.clone()),
                started_at: attempt.started_at,
                ended_at: attempt.ended_at,
            })
            .collect::<Vec<_>>();
        astra_services::event_ingestion::ModelInvocationRecord {
            run_generation: self.site.generation,
            run_id: Some(self.site.run_id),
            turn: self.site.turn,
            round: self.site.round,
            operation_id: self.operation_id.into(),
            logical_attempt: self.logical_attempt,
            purpose: self.purpose.as_str().into(),
            model: self.model.into(),
            provider: self.provider.into(),
            status,
            finish_reason: output.and_then(|output| output.finish_reason.clone()),
            effective_finish_reason: output
                .and_then(LlmCallResult::lifecycle_finish_reason)
                .filter(|effective| {
                    output.and_then(|output| output.finish_reason.as_deref()) != Some(*effective)
                })
                .map(str::to_owned),
            error_kind: error.map(|error| error.kind.as_str().into()),
            error_message: error
                .filter(|_| capture_bodies)
                .map(|error| error.message.clone()),
            usage: ModelUsage::from_canonical(usage),
            provider_response_id: output
                .and_then(|output| output.response_id.clone())
                .or_else(|| {
                    attempts
                        .iter()
                        .rev()
                        .find_map(|attempt| attempt.provider_response_id.clone())
                }),
            ttft_ms: self.ttft_ms,
            duration_ms: self.duration_ms,
            tool_calls: output
                .map(LlmCallResult::requested_tools)
                .unwrap_or_default(),
            input: None,
            output: output.map(|output| {
                astra_services::event_ingestion::TraceBody::captured(
                    &output.full_text,
                    capture_bodies,
                )
            }),
            attempts,
            created_at: self.ended_at.to_rfc3339(),
        }
    }
}
