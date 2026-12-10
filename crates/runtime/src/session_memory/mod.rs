//! Background session-memory (`session-memory.md`) extraction.
//!
//! Session discovery, close and handoff schedule asynchronous extraction.
//! The durable Session lifecycle owns coordination and [`runner::run_extraction`]
//! owns the worker body. Ordinary turns do not schedule extraction.
//!
//! Observability: every attempt emits exactly one
//! [`astra_services::session_journal::JournalEvent::session_memory_extraction`]
//! event routed through the existing `IngestionSender` →
//! `agent_events` pipeline. UX: [`activity::BackgroundActivityBroker`]
//! fans out lifecycle signals the CLI bridges into `StreamEvent`.

pub mod activity;
pub(crate) mod durable;
pub mod health;
pub mod request;
pub mod runner;
pub mod service;

pub use activity::{BackgroundActivity, BackgroundActivityBroker};
pub use request::{CanonicalExtraction, ExtractionRequest};
#[cfg(test)]
pub use service::ConstMemoryInferenceResolver;
pub use service::{
    EXTRACTION_MAX_OUTPUT_TOKENS, EXTRACTION_WORK_TIMEOUT, LLM_TIMEOUT, MemoryExtractionService,
    MemoryInferenceResolver,
};
