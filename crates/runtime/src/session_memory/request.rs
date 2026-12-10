//! Request / outcome POD for [`crate::session_memory::MemoryExtractionService`].

use astra_turn_types::session_facts::SessionFacts;

/// Inputs for one extraction attempt. Owned so the whole bundle can
/// cross a `tokio::spawn` boundary without borrowing from turn state.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExtractionRequest {
    pub inference_scope: astra_turn_types::InferenceInvocationScope,
    /// Canonical source and progress for durable background extraction.
    /// The transcript remains owned by Context, rather than copied into work.
    pub canonical: CanonicalExtraction,
    pub session_facts: SessionFacts,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CanonicalExtraction {
    pub head: astra_turn_types::SessionContextHeadV1,
    pub next_batch: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_snapshot: Option<String>,
    /// Fingerprint of the authoritative working snapshot used by this extraction.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_fingerprint: Option<String>,
}

impl ExtractionRequest {
    #[must_use]
    pub fn session_id(&self) -> Option<&str> {
        self.inference_scope.session_id()
    }

    #[must_use]
    pub fn turn_number(&self) -> Option<u32> {
        self.inference_scope.turn()
    }
}
