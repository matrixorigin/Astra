//! Typed execution boundary for memory-related inference.
//!
//! Memory consumers depend on [`MemoryInferencePort`], not provider connection
//! details. Server-side callers use the admitted model route; edge CLI callers
//! implement the same port through Astra Server.

#[cfg(test)]
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use astra_turn_core::thinking_config::ThinkingConfig;
use astra_turn_types::InferencePurpose;
use async_trait::async_trait;
use serde_json::Value;

use crate::turn::llm::client::{LlmCall, LlmExecutionRoute, global_llm_client};

#[cfg(test)]
use crate::turn::llm::client::call_llm_nonstream;

/// One typed inference request issued by memory extraction or retrieval.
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

pub type MemoryInferenceClient = Arc<dyn MemoryInferencePort>;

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

pub(crate) struct DurableMemoryInferenceClient {
    offering_id: String,
    model_name: String,
    shared_pool: astra_core::SharedPool,
    model_service: Arc<dyn astra_services::ModelService>,
    user_id: String,
}

impl DurableMemoryInferenceClient {
    pub(crate) fn new(
        offering_id: String,
        model_name: String,
        shared_pool: astra_core::SharedPool,
        model_service: Arc<dyn astra_services::ModelService>,
        user_id: impl Into<String>,
    ) -> Self {
        Self {
            offering_id,
            model_name,
            shared_pool,
            model_service,
            user_id: user_id.into(),
        }
    }
}

impl std::fmt::Debug for DurableMemoryInferenceClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurableMemoryInferenceClient")
            .field("offering_id", &self.offering_id)
            .field("model_name", &self.model_name)
            .finish()
    }
}

#[async_trait]
impl MemoryInferencePort for DurableMemoryInferenceClient {
    fn model_name(&self) -> &str {
        &self.model_name
    }

    async fn complete(
        &self,
        request: MemoryInferenceRequest<'_>,
    ) -> Result<MemoryInferenceResponse, astra_core::ClassifiedError> {
        // Reuse the run/completion admission contract for every background
        // provider attempt. Never retain stale plaintext routes in the client.
        let execution = self
            .model_service
            .admit_model_offering(self.user_id.clone(), self.offering_id.clone())
            .await
            .map_err(|(status, axum::Json(error))| {
                astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::PolicyDenied,
                    format!("Memory model admission failed ({status}): {}", error.detail),
                )
            })?;
        // Retrieval reranking is a typed batched judgment. Its output budget
        // is a minimum needed to represent every candidate decision, rather
        // than a best-effort generation ceiling. Reject an admitted Offering
        // that cannot satisfy that contract before reserving durable inference
        // state or contacting the provider; callers can then use their normal
        // deterministic fallback without treating truncated JSON as a model
        // decision.
        if request.purpose == InferencePurpose::MemoryRetrievalRerank
            && astra_turn_types::output_budget_exceeds_completion_cap(
                request.max_output_tokens,
                execution.max_completion_tokens,
            )
        {
            tracing::warn!(
                offering_id = %self.offering_id,
                model_name = %execution.model_name,
                configured_max_completion_tokens = ?execution.max_completion_tokens,
                required_output_tokens = request.max_output_tokens,
                "memory judgment route cannot emit a complete typed answer; no provider request dispatched"
            );
            return Err(astra_core::ClassifiedError::new(
                astra_core::ErrorKind::ResourceLimit,
                "memory judgment Offering output limit is below the required typed answer budget",
            ));
        }
        let memory_thinking = if execution.subscription.is_some() {
            // The subscription Responses contract does not accept the
            // explicit Off setting, even if its model advertises "none".
            ThinkingConfig::ModelDefault
        } else if execution.inference_protocol
            == Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses)
        {
            ThinkingConfig::bounded_auxiliary(
                &execution.provider,
                execution
                    .thinking_capability
                    .map(|capability| capability.as_str()),
                execution.thinking_protocol.unwrap_or_else(|| {
                    astra_core::model_wire::thinking::canonical_thinking_protocol(
                        &execution.provider,
                        &execution.base_url,
                        execution.upstream_model_name(),
                    )
                }),
                execution.supported_reasoning_efforts.as_deref(),
            )
        } else {
            ThinkingConfig::Off
        };
        let memory_temperature = if execution.subscription.is_some()
            || execution.inference_protocol
                == Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses)
        {
            None
        } else {
            Some(request.preferred_temperature)
        };
        let route = LlmExecutionRoute::from_admitted(&execution);
        let ledger = crate::turn::llm::durable::DurableInferenceLedger::new(
            self.shared_pool.clone(),
            &self.user_id,
            execution.clone(),
        );
        let result = ledger
            .execute_nonstream(
                global_llm_client(),
                request.invocation_scope.clone(),
                LlmCall {
                    purpose: request.purpose,
                    messages: request.messages,
                    tools: &[],
                    cache_capability: None,
                    route,
                    max_output_tokens: Some(request.max_output_tokens),
                    temperature: memory_temperature,
                    thinking: &memory_thinking,
                },
                request.deadline,
            )
            .await
            .into_result()?;
        Ok(MemoryInferenceResponse {
            text: result.full_text,
            model_used: result.model_used,
            judgment_provenance: result.judgment_provenance,
        })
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
