//! Agentic SSE chat loop — split into submodules for future extraction to `astra-runtime`.
//!
//! Public surface for the crate root: `ChatTurnParams`, `stream_chat_sse`, `edge_executor_instance_id`.
//! The main loop lives under [`sse_loop`] (`mod.rs` entry + `agentic_sse_loop` / `agentic_loop_turn`).

mod edge_executor;
mod params;
mod sse_loop;
mod verdict_reports;

#[cfg(test)]
mod tests;

pub(crate) use edge_executor::{
    try_edge_executor_instance_id, try_edge_executor_instance_id_typed,
};
#[cfg(test)]
pub(crate) use params::AskUserChoice;
pub(crate) use params::BasicCliChatContext;
pub(crate) use params::DEFAULT_TURN_INDEX;
pub(crate) use params::{
    ApprovalOutcome, ApprovalRequest, ApprovalRequestTx, ApprovalResponse, AskUserAnnotation,
    AskUserAnswers, AskUserPrompt, AskUserQuestion, AskUserQuestionAnswer, AskUserRequest,
    AskUserRequestTx, AskUserResponse, ExecutionTimeBudgetClock,
    INTERACTIVE_REQUEST_CHANNEL_CAPACITY, InteractiveRequestEnqueueError, PlanReviewDecision,
    PlanReviewRequest, PlanReviewRequestTx, STREAM_EVENT_CHANNEL_CAPACITY, SharedStreamEventSink,
    StreamEvent, StreamEventRx, StreamEventTx, ToolProgressSink, enqueue_interactive_request,
    stream_event_channel,
};
pub(crate) use params::{ChatTurnParams, CliExecutorObserver};
// Only the settlement-boundary test in `crate::cli::turn::turn_settlement`
// reaches through this far; the production host also requires retry provenance.
#[cfg(test)]
pub(crate) use sse_loop::is_pre_admission_rejection;
pub(crate) use sse_loop::stream_chat_sse;

#[cfg(test)]
pub(crate) use sse_loop::WORKSPACE_HOST_VALIDATION_FOR_TEST;

#[cfg(test)]
pub(crate) use sse_loop::retain_cli_executor;
