//! Typed execution boundary for memory-related inference.
//!
//! Memory relevance evaluation depends on [`MemoryInferencePort`], not provider
//! connection details.

#[cfg(test)]
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
use astra_turn_core::thinking_config::ThinkingConfig;
use astra_turn_types::InferencePurpose;
use async_trait::async_trait;
use serde_json::Value;

#[cfg(test)]
use crate::turn::llm::client::{LlmCall, LlmExecutionRoute, global_llm_client};

#[cfg(test)]
use crate::turn::llm::client::call_llm_nonstream;

/// One typed inference request issued by memory relevance evaluation.
///
/// Purpose is explicit at this boundary so an Astra Server proxy can preserve
/// attribution while a direct provider adapter can keep Astra-only metadata
/// out of the upstream provider payload.
#[derive(Debug, Clone, Copy)]
pub struct MemoryInferenceRequest<'a> {
    pub purpose: InferencePurpose,
    pub invocation_scope: &'a astra_turn_types::InferenceInvocationScope,
    pub messages: &'a [Value],
    pub max_output_tokens: usize,
    /// Internal preference for deterministic judgments; a route without verified sampling support uses its provider default.
    pub preferred_temperature: f64,
    pub deadline: Duration,
}

/// Execution facts travel with text across both direct and Server boundaries.
#[derive(Debug, Clone)]
pub struct MemoryInferenceResponse {
    pub text: String,
    pub model_used: String,
    pub judgment_provenance: Option<astra_turn_types::JudgmentResponseProvenance>,
}

/// Execution boundary used by all memory inference consumers.
///
/// Implementations may execute directly against a provider or through an
/// authenticated Astra Server. Consumers never infer transport from a URL or
/// provider name.
#[async_trait]
pub trait MemoryInferencePort: Send + Sync + std::fmt::Debug {
    fn model_name(&self) -> &str;

    async fn complete(
        &self,
        request: MemoryInferenceRequest<'_>,
    ) -> Result<MemoryInferenceResponse, astra_core::ClassifiedError>;
}

#[async_trait]
impl<T> MemoryInferencePort for Arc<T>
where
    T: MemoryInferencePort + ?Sized,
{
    fn model_name(&self) -> &str {
        self.as_ref().model_name()
    }

    async fn complete(
        &self,
        request: MemoryInferenceRequest<'_>,
    ) -> Result<MemoryInferenceResponse, astra_core::ClassifiedError> {
        self.as_ref().complete(request).await
    }
}

/// Direct provider fixture for inference tests.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct DirectMemoryInferenceClient {
    pub(crate) usage_attestation: Option<astra_services::models::GenesisUsageAttestation>,
    pub(crate) inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub(crate) response_scope: Option<String>,
    pub(crate) supported_reasoning_efforts: Option<Vec<String>>,
    pub(crate) fixed_temperature: Option<f64>,
    pub(crate) thinking_protocol: Option<astra_core::model_wire::thinking::ThinkingProtocol>,
    pub(crate) base_url: String,
    pub(crate) api_key: String,
    pub(crate) model_name: String,
    pub(crate) wire_model_name: Option<String>,
    pub(crate) provider: String,
    pub(crate) header_overrides: HashMap<String, String>,
    pub(crate) request_body_overrides: Option<serde_json::Map<String, serde_json::Value>>,
    pub(crate) completions_url_override: Option<String>,
    pub(crate) request_timeout: Option<Duration>,
}

#[cfg(test)]
impl DirectMemoryInferenceClient {
    fn execution_route(&self) -> LlmExecutionRoute<'_> {
        LlmExecutionRoute {
            usage_attestation: self.usage_attestation.as_ref(),
            device_binding: None,
            inference_protocol: self.inference_protocol,
            response_scope: self.response_scope.as_deref(),
            subscription: None,
            fixed_temperature: self.fixed_temperature,
            supported_reasoning_efforts: self.supported_reasoning_efforts.as_deref(),
            thinking_protocol: self.thinking_protocol,
            model_name: &self.model_name,
            wire_model_name: self.wire_model_name.as_deref(),
            api_key: &self.api_key,
            base_url: &self.base_url,
            provider: &self.provider,
            header_overrides: (!self.header_overrides.is_empty()).then_some(&self.header_overrides),
            request_body_overrides: self.request_body_overrides.as_ref(),
            completions_url_override: self.completions_url_override.as_deref(),
            request_timeout: self.request_timeout,
        }
    }
}

#[cfg(test)]
impl std::fmt::Debug for DirectMemoryInferenceClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectMemoryInferenceClient")
            .field("model_name", &self.model_name)
            .field("wire_model_name", &self.wire_model_name)
            .field("provider", &self.provider)
            .field("credential_present", &!self.api_key.is_empty())
            .field("header_count", &self.header_overrides.len())
            .field(
                "request_body_overrides_present",
                &self.request_body_overrides.is_some(),
            )
            .field(
                "completions_url_override_present",
                &self.completions_url_override.is_some(),
            )
            .field("request_timeout", &self.request_timeout)
            .finish()
    }
}

#[cfg(test)]
#[async_trait]
impl MemoryInferencePort for DirectMemoryInferenceClient {
    fn model_name(&self) -> &str {
        &self.model_name
    }

    async fn complete(
        &self,
        request: MemoryInferenceRequest<'_>,
    ) -> Result<MemoryInferenceResponse, astra_core::ClassifiedError> {
        let result = call_llm_nonstream(
            global_llm_client(),
            LlmCall {
                purpose: request.purpose,
                messages: request.messages,
                tools: &[],
                cache_capability: None,
                route: self.execution_route(),
                max_output_tokens: Some(request.max_output_tokens),
                temperature: Some(request.preferred_temperature),
                thinking: &ThinkingConfig::Off,
            },
            request.deadline,
        )
        .await?;
        Ok(MemoryInferenceResponse {
            text: result.full_text,
            model_used: result.model_used,
            judgment_provenance: result.judgment_provenance,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn direct_client() -> DirectMemoryInferenceClient {
        DirectMemoryInferenceClient {
            usage_attestation: None,
            inference_protocol: None,
            response_scope: None,
            supported_reasoning_efforts: None,
            fixed_temperature: None,
            thinking_protocol: None,
            base_url: "https://api.example.com/v1".into(),
            api_key: "sk-test".into(),
            model_name: "qwen-flash".into(),
            wire_model_name: None,
            provider: "openai".into(),
            request_body_overrides: None,
            header_overrides: HashMap::new(),
            completions_url_override: None,
            request_timeout: None,
        }
    }

    #[test]
    fn direct_provider_client_clones_execution_material() {
        let cloned = direct_client().clone();
        assert_eq!(cloned.base_url, "https://api.example.com/v1");
        assert_eq!(cloned.api_key, "sk-test");
        assert_eq!(cloned.model_name, "qwen-flash");
    }

    #[test]
    fn direct_provider_client_debug_redacts_execution_material() {
        let debug = format!("{:?}", direct_client());
        assert!(debug.contains("DirectMemoryInferenceClient"));
        assert!(debug.contains("qwen-flash"));
        assert!(!debug.contains("sk-test"));
        assert!(!debug.contains("api.example.com"));
    }
}
