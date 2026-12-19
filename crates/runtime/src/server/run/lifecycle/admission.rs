//! Run capacity admission and durable event metrics.
//!
//! This module handles:
//! - Run admission timeouts and capacity errors
//! - Metrics registration for admission and durable events

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::http::StatusCode;
use serde_json::{Map, Value, json};

use astra_core::{ErrorResponse, error_response_coded, error_response_coded_with_metadata};

use super::run_state::{
    DurableRunEventBatchBudget, durable_event_type, durable_run_event_estimated_bytes,
};

pub(super) const DEFAULT_RUN_ADMISSION_TIMEOUT_SECS: u64 = 30;
pub(super) const METRIC_RUN_ADMISSION_ATTEMPTS_TOTAL: &str = "astra_run_admission_attempts_total";
pub(super) const METRIC_RUN_ADMISSION_WAIT_MS_TOTAL: &str = "astra_run_admission_wait_ms_total";
pub(super) const METRIC_RUN_ADMISSION_WEIGHT_UNITS_TOTAL: &str =
    "astra_run_admission_weight_units_total";
pub(super) const METRIC_DURABLE_RUN_EVENT_BATCHES_TOTAL: &str =
    "astra_durable_run_event_batches_total";
pub(super) const METRIC_DURABLE_RUN_EVENT_ROWS_TOTAL: &str = "astra_durable_run_event_rows_total";
pub(super) const METRIC_DURABLE_RUN_EVENT_BYTES_TOTAL: &str = "astra_durable_run_event_bytes_total";
pub(super) const METRIC_DURABLE_RUN_EVENT_ROW_BUDGET: &str = "astra_durable_run_event_row_budget";
pub(super) const METRIC_DURABLE_RUN_EVENT_BYTE_BUDGET: &str = "astra_durable_run_event_byte_budget";
/// Phase-0 observed behavior: run admission is count-based and every run
/// consumes one unit regardless of prompt size.
pub(super) const CURRENT_RUN_ADMISSION_WEIGHT_UNITS: u64 = 1;

pub(super) fn run_admission_timeout() -> Duration {
    Duration::from_secs(DEFAULT_RUN_ADMISSION_TIMEOUT_SECS)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunAdmissionError {
    Timeout,
    Closed,
    /// The caller cancelled while it was waiting for capacity.  This is not a
    /// capacity failure: the durable cancel transition remains authoritative.
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PreSpawnFailureCode {
    RunAdmissionTimeout,
    RunAdmissionClosed,
    PreSpawnFailure,
    SessionContextNeedsRepair,
    ContextCompactionPendingInput,
    WeightedSessionAdmissionRejected,
}

impl PreSpawnFailureCode {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::RunAdmissionTimeout => "run_admission_timeout",
            Self::RunAdmissionClosed => "run_admission_closed",
            Self::PreSpawnFailure => "pre_spawn_failure",
            Self::SessionContextNeedsRepair => "session_context_needs_repair",
            Self::ContextCompactionPendingInput => "context_compaction_pending_input",
            Self::WeightedSessionAdmissionRejected => "weighted_session_admission_rejected",
        }
    }
}

impl From<RunAdmissionError> for PreSpawnFailureCode {
    fn from(value: RunAdmissionError) -> Self {
        match value {
            RunAdmissionError::Timeout => Self::RunAdmissionTimeout,
            RunAdmissionError::Closed => Self::RunAdmissionClosed,
            // A cancellation is normally handled without a failure
            // transition.  Keep this conversion total so synchronous callers
            // cannot accidentally panic if they opt into cancellable wait.
            RunAdmissionError::Cancelled => Self::PreSpawnFailure,
        }
    }
}

pub(super) fn empty_pre_admission_terminal() -> Value {
    json!({
        "event_type": "run_finished",
        "data": {"total_prompt_tokens": 0, "total_completion_tokens": 0}
    })
}

pub(super) fn pre_spawn_failure_terminal_events(
    message: &str,
    failure_code: PreSpawnFailureCode,
    mut terminal: Value,
) -> [Value; 2] {
    let error_code = failure_code.as_str();
    terminal["data"]["error"] = json!(message);
    terminal["data"]["error_code"] = json!(error_code);
    terminal["data"]["error_kind"] = json!("server_error");
    terminal["data"]["source"] = json!(match failure_code {
        PreSpawnFailureCode::RunAdmissionTimeout | PreSpawnFailureCode::RunAdmissionClosed =>
            "pre_admission",
        PreSpawnFailureCode::PreSpawnFailure
        | PreSpawnFailureCode::SessionContextNeedsRepair
        | PreSpawnFailureCode::ContextCompactionPendingInput
        | PreSpawnFailureCode::WeightedSessionAdmissionRejected => "run_preparation",
    });
    [
        json!({
            "event_type": "run_error",
            "data": {
                "error": message,
                "error_code": error_code,
                "error_kind": "server_error",
            },
        }),
        terminal,
    ]
}

pub(super) fn classified_terminal_error_code(error: &astra_core::ClassifiedError) -> String {
    if let Some(details_json) = error.details_json.as_deref()
        && let Ok(Value::Object(details)) = serde_json::from_str::<Value>(details_json)
    {
        match details.get("source").and_then(Value::as_str) {
            Some(astra_services::models::MOI_MODEL_GATEWAY_ERROR_SOURCE) => {
                if let Some(error_code) =
                    details
                        .get("error_code")
                        .and_then(Value::as_str)
                        .filter(|code| {
                            astra_services::models::is_safe_moi_model_gateway_error_code(code)
                        })
                {
                    return error_code.to_string();
                }
            }
            Some("work_admission")
                if details.get("error_kind").and_then(Value::as_str)
                    == Some("work_lifecycle_topology_conflict") =>
            {
                return "work_lifecycle_topology_conflict".to_string();
            }
            Some(crate::server::server_loop_host::HOST_EVENT_ROUTER_SOURCE)
                if details.get("error_code").and_then(Value::as_str)
                    == Some(
                        crate::server::server_loop_host::HOST_EVENT_ROUTE_CONTRACT_ERROR_CODE,
                    ) =>
            {
                return crate::server::server_loop_host::HOST_EVENT_ROUTE_CONTRACT_ERROR_CODE
                    .to_string();
            }
            _ => {}
        }
    }
    error.kind.as_str().to_string()
}

/// Return bounded provider response evidence and negotiated gateway facts.
pub(super) fn classified_terminal_error_metadata(
    error: &astra_core::ClassifiedError,
) -> Map<String, Value> {
    astra_services::models::ModelErrorMetadata::from_error(error)
        .map_or_else(Map::new, |metadata| metadata.wire_fields())
}

pub(super) fn register_run_admission_metrics(
    registry: &astra_turn_core::pipeline_metrics::MetricsRegistry,
) {
    registry.register_counter(
        METRIC_RUN_ADMISSION_ATTEMPTS_TOTAL,
        "Run admission attempts by outcome.",
    );
    registry.register_counter(
        METRIC_RUN_ADMISSION_WAIT_MS_TOTAL,
        "Total milliseconds spent waiting for run admission by outcome.",
    );
    registry.register_counter(
        METRIC_RUN_ADMISSION_WEIGHT_UNITS_TOTAL,
        "Current count-based run-admission units by outcome; Phase 0 records one unit per run regardless of context size.",
    );
}

pub(super) fn register_durable_run_event_metrics(
    registry: &astra_turn_core::pipeline_metrics::MetricsRegistry,
) {
    registry.register_counter(
        METRIC_DURABLE_RUN_EVENT_BATCHES_TOTAL,
        "Durable run event batches by terminal persistence path, outcome, and compaction state.",
    );
    registry.register_counter(
        METRIC_DURABLE_RUN_EVENT_ROWS_TOTAL,
        "Durable run event rows by terminal persistence path, outcome, and compaction state.",
    );
    registry.register_counter(
        METRIC_DURABLE_RUN_EVENT_BYTES_TOTAL,
        "Estimated durable run event bytes by terminal persistence path, outcome, and compaction state.",
    );
    registry.register_gauge(
        METRIC_DURABLE_RUN_EVENT_ROW_BUDGET,
        "Configured maximum durable run event rows per terminal batch.",
    );
    registry.register_gauge(
        METRIC_DURABLE_RUN_EVENT_BYTE_BUDGET,
        "Configured maximum estimated durable run event bytes per terminal batch.",
    );
    refresh_durable_run_event_budget_metrics(registry);
}

#[cfg(test)]
mod model_gateway_error_tests {
    use super::*;

    #[test]
    fn trusted_model_gateway_error_projects_stable_terminal_fields() {
        let error = astra_core::ClassifiedError::new(
            astra_core::ErrorKind::Unknown,
            "MOI model gateway rejected inference: insufficient_credit",
        )
        .with_details_json(
            json!({
                "source": "moi_model_gateway",
                "http_status": 402,
                "error_code": "insufficient_credit",
                "retryable": false,
                "action": "open_billing_overview",
            })
            .to_string(),
        );

        assert_eq!(
            classified_terminal_error_code(&error),
            "insufficient_credit"
        );
        assert_eq!(
            classified_terminal_error_metadata(&error),
            Map::from_iter([
                (
                    "source".to_string(),
                    Value::String("moi_model_gateway".to_string()),
                ),
                ("retryable".to_string(), Value::Bool(false)),
                (
                    "action".to_string(),
                    Value::String("open_billing_overview".to_string()),
                ),
                ("http_status".to_string(), Value::from(402)),
            ])
        );
    }
}

pub(super) fn refresh_durable_run_event_budget_metrics(
    registry: &astra_turn_core::pipeline_metrics::MetricsRegistry,
) {
    let budget = DurableRunEventBatchBudget::default();
    registry.set_gauge(
        METRIC_DURABLE_RUN_EVENT_ROW_BUDGET,
        &[],
        budget.row_budget as f64,
    );
    registry.set_gauge(
        METRIC_DURABLE_RUN_EVENT_BYTE_BUDGET,
        &[],
        budget.byte_budget as f64,
    );
}

pub(super) fn duration_millis_u64(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

pub(super) fn record_durable_run_event_batch_metrics(
    registry: Option<&Arc<astra_turn_core::pipeline_metrics::MetricsRegistry>>,
    path: &'static str,
    outcome: &'static str,
    events: &[Value],
) {
    if events.is_empty() {
        return;
    }
    let Some(registry) = registry else {
        return;
    };
    register_durable_run_event_metrics(registry);
    refresh_durable_run_event_budget_metrics(registry);
    let compacted = events
        .iter()
        .any(|event| durable_event_type(event) == Some("durable_events_compacted"));
    let compacted_label = if compacted { "true" } else { "false" };
    let labels = &[
        ("path", path),
        ("outcome", outcome),
        ("compacted", compacted_label),
    ];
    registry.increment_counter(METRIC_DURABLE_RUN_EVENT_BATCHES_TOTAL, labels, 1);
    registry.increment_counter(
        METRIC_DURABLE_RUN_EVENT_ROWS_TOTAL,
        labels,
        events.len().try_into().unwrap_or(u64::MAX),
    );
    registry.increment_counter(
        METRIC_DURABLE_RUN_EVENT_BYTES_TOTAL,
        labels,
        events
            .iter()
            .map(durable_run_event_estimated_bytes)
            .sum::<usize>()
            .try_into()
            .unwrap_or(u64::MAX),
    );
}
