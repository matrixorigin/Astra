use async_trait::async_trait;
use axum::{Json, http::StatusCode};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeStruct};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{QueryBuilder, Row, query, query_scalar};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, hash_map::RandomState},
    hash::BuildHasher,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;

use crate::auth::FernetTokenEncryptor;
use astra_core::model_wire::thinking::{ThinkingProtocol, canonical_thinking_protocol};
use astra_turn_types::ModelSelector;
mod catalog_reader;
mod device;
pub use device::device_admission_error;
mod genesis;
mod genesis_usage;
pub use genesis_usage::GenesisUsageAttestation;
mod thinking_probe;
use astra_core::{
    ErrorKind, ErrorResponse, MatrixOneSettings, SharedPool,
    classify_model_resolution_error_message, error_response, error_response_coded, internal_error,
};
pub use catalog_reader::{
    AuthorizedModelCatalogCache, AuthorizedModelCatalogReader, read_authorized_model_catalog,
};
use thinking_probe::{
    ThinkingProbeSnapshot, cached_capability, cached_efforts, probe_chat_protocol, probe_identity,
};

// ── Data types ───────────────────────────────────────────────────────────────

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq)]
pub struct PricingData {
    /// Input price in USD per token.
    #[serde(default)]
    pub prompt: f64,
    /// Output price in USD per token.
    #[serde(default)]
    pub completion: f64,
    /// Cached-input price in USD per token. Missing means the rate is unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<f64>,
    /// Cache-creation price in USD per token. Missing means the rate is unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<f64>,
}

/// Administrator-supplied rates. Unlike legacy usage accounting, every
/// component needed to publish a price must be explicit at the write boundary.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ConfiguredPricingData {
    pub currency: String,
    pub unit: String,
    pub prompt: f64,
    pub completion: f64,
    pub cache_read: Option<f64>,
    pub cache_write: Option<f64>,
}

impl ConfiguredPricingData {
    fn validate(&self) -> Result<(), String> {
        if self.currency != "USD" || self.unit != "per_token" {
            return Err("pricing requires currency=USD and unit=per_token".into());
        }
        validate_pricing_data(&PricingData {
            prompt: self.prompt,
            completion: self.completion,
            cache_read: self.cache_read,
            cache_write: self.cache_write,
        })
    }
}

/// Configured catalog rate, not a provider bill or a task-cost estimate.
/// Missing pricing remains `None`; an explicitly configured zero is valid.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModelCatalogPricing {
    pub currency: String,
    pub unit: String,
    pub source: String,
    pub prompt: f64,
    pub completion: f64,
    pub cache_read: Option<f64>,
    pub cache_write: Option<f64>,
    /// Model configuration update, which need not be a price change.
    pub configuration_updated_at: String,
}

fn catalog_pricing_from_stored(raw: &str, updated_at: &str) -> Option<ModelCatalogPricing> {
    let price = configured_pricing_from_stored(raw)?;
    let updated_at = updated_at.trim();
    if updated_at.is_empty() {
        return None;
    }
    Some(ModelCatalogPricing {
        currency: "USD".into(),
        unit: "per_token".into(),
        source: "configured".into(),
        prompt: price.prompt,
        completion: price.completion,
        cache_read: price.cache_read,
        cache_write: price.cache_write,
        configuration_updated_at: updated_at.into(),
    })
}

pub(crate) fn configured_pricing_from_stored(raw: &str) -> Option<ConfiguredPricingData> {
    let price = serde_json::from_str::<ConfiguredPricingData>(raw).ok()?;
    price.validate().ok()?;
    Some(price)
}

/// Immutable configured price basis captured at model admission. This is an
/// admission-rate estimate basis, not a verified provider bill. Private fields
/// ensure that only validated USD-per-token rates enter the inference ledger.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct InferencePriceSnapshot {
    calculation_version: u32,
    #[serde(flatten)]
    pricing: ModelCatalogPricing,
}

impl InferencePriceSnapshot {
    fn from_configured(raw: &str, configuration_updated_at: &str) -> Option<Self> {
        Some(Self {
            calculation_version: 1,
            pricing: catalog_pricing_from_stored(raw, configuration_updated_at)?,
        })
    }

    /// Decode retained evidence without consulting today's model catalog.
    /// Unsupported versions or malformed rates remain unknown.
    pub fn from_stored(raw: &str) -> Option<Self> {
        #[derive(Deserialize)]
        struct Stored {
            calculation_version: u32,
            #[serde(flatten)]
            pricing: ModelCatalogPricing,
        }
        let stored: Stored = serde_json::from_str(raw).ok()?;
        let price = &stored.pricing;
        if stored.calculation_version != 1
            || price.currency != "USD"
            || price.unit != "per_token"
            || price.source != "configured"
            || price.configuration_updated_at.trim().is_empty()
        {
            return None;
        }
        validate_pricing_data(&PricingData {
            prompt: price.prompt,
            completion: price.completion,
            cache_read: price.cache_read,
            cache_write: price.cache_write,
        })
        .ok()?;
        Some(Self {
            calculation_version: stored.calculation_version,
            pricing: stored.pricing,
        })
    }

    /// All token lanes must be observed. In particular, an absent cache count
    /// is not zero, and an observed cache count needs its own configured rate.
    pub fn estimated_cost_usd(
        &self,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        cache_read_tokens: Option<u64>,
        cache_write_tokens: Option<u64>,
    ) -> Option<f64> {
        PricingData {
            prompt: self.pricing.prompt,
            completion: self.pricing.completion,
            cache_read: self.pricing.cache_read,
            cache_write: self.pricing.cache_write,
        }
        .estimated_cost_usd(
            input_tokens?,
            output_tokens?,
            cache_read_tokens?,
            cache_write_tokens?,
        )
    }
}

impl PricingData {
    #[must_use]
    pub fn is_valid(&self) -> bool {
        validate_pricing_data(self).is_ok()
    }

    /// Estimate cost from token counts using the canonical USD-per-token unit.
    /// Every rate used by the sample must be explicit. A sample containing
    /// cache tokens is unpriced when its corresponding cache rate is absent;
    /// callers must not invent provider-specific discounts or charge the
    /// ordinary input rate for an unknown cache rate.
    pub fn estimated_cost_usd(
        &self,
        input_tokens: u64,
        output_tokens: u64,
        cache_read_tokens: u64,
        cache_write_tokens: u64,
    ) -> Option<f64> {
        let valid_rate = |rate: f64| (rate.is_finite() && rate >= 0.0).then_some(rate);
        let prompt = valid_rate(self.prompt)?;
        let completion = valid_rate(self.completion)?;
        let cache_read = match (cache_read_tokens, self.cache_read) {
            (0, _) => 0.0,
            (_, Some(rate)) => valid_rate(rate)?,
            (_, None) => return None,
        };
        let cache_write = match (cache_write_tokens, self.cache_write) {
            (0, _) => 0.0,
            (_, Some(rate)) => valid_rate(rate)?,
            (_, None) => return None,
        };
        let cost = input_tokens as f64 * prompt
            + output_tokens as f64 * completion
            + cache_read_tokens as f64 * cache_read
            + cache_write_tokens as f64 * cache_write;
        cost.is_finite().then_some(cost)
    }
}

fn validate_pricing_data(pricing: &PricingData) -> Result<(), String> {
    for (field, value) in [
        ("prompt", Some(pricing.prompt)),
        ("completion", Some(pricing.completion)),
        ("cache_read", pricing.cache_read),
        ("cache_write", pricing.cache_write),
    ] {
        let Some(value) = value else { continue };
        if !value.is_finite() || value < 0.0 {
            return Err(format!(
                "pricing.{field} must be a finite non-negative USD-per-token rate"
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct QuirksData {
    /// Explicit transport for this offering; credentials remain independent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    /// Declared Responses reasoning history requirement; absent is conservative.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    /// Administrator-declared reasoning controls for this deployment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supported_reasoning_efforts: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fixed_temperature: Option<f64>,
    /// Explicit OpenAI-chat control protocol; None uses the maintained adapter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_protocol: Option<astra_core::model_wire::thinking::ThinkingProtocol>,
    #[serde(default)]
    pub preserve_reasoning_content: bool,
    #[serde(default)]
    pub no_parallel_tool_calls: bool,
    #[serde(default)]
    pub tool_choice_required: bool,
    #[serde(default)]
    pub strict_tool_call_ids: bool,
    #[serde(default)]
    pub no_system_message: bool,
    #[serde(default)]
    pub system_as_user_prefix: bool,
    /// Upstream model name sent in the `model` field of the LLM request.
    ///
    /// When the local registry needs to track the same upstream model under
    /// multiple local rows (different providers, base URLs, or credentials —
    /// e.g. `deepseek-v4-pro` wired as `provider=openai` on
    /// `api.deepseek.com`, plus a second row `deepseek-v4-pro-anthropic`
    /// wired as `provider=anthropic` on `api.deepseek.com/anthropic`), the
    /// two rows must have different local `model_name`s (UNIQUE constraint
    /// on the DB column) while still sending the SAME literal name to the
    /// upstream API. `wire_model_name` is that literal upstream name;
    /// when `None`, the local `model_name` is used as-is.
    ///
    /// Lives inside `QuirksData` — stored as JSON in the `quirks_json`
    /// column — so adding it required no DB migration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire_model_name: Option<String>,
    /// Explicit prompt-cache behavior for this concrete model deployment.
    ///
    /// OpenAI-compatible transport does not imply OpenAI-compatible cache
    /// semantics. Storing this in `quirks_json` lets operators classify a
    /// deployment once (provider + endpoint + upstream model) without baking
    /// model-name guesses into runtime hot paths. `reuse_scope` captures how far
    /// cache reuse actually survives (`conversation_turns` vs `intra_turn_rounds`)
    /// so harness/runtime/CLI can adapt behavior without model-name branches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_capability: Option<PromptCacheCapabilityData>,
    /// Additional top-level request body fields to merge into outbound
    /// provider payloads for this model row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_body_overrides: Option<Map<String, Value>>,
    /// Custom headers to send during connectivity probes.
    ///
    /// Some providers (e.g., Kimi) require specific User-Agent or other
    /// headers to identify coding agents. Without these, probes return 403.
    /// Example: `{"User-Agent": "claude-code/1.0"}`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_headers: Option<Map<String, Value>>,
    /// Override the probe endpoint path (appended to base_url).
    ///
    /// Some providers use non-standard endpoints. For example, Kimi uses
    /// `/messages` (Anthropic-style) despite using OpenAI-compatible auth.
    /// Default: `/chat/completions` for openai, `/messages` for anthropic.
    /// Example: `"/messages"`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_endpoint: Option<String>,
    /// Custom headers to send with every actual LLM request (not just probes).
    ///
    /// Some providers require specific headers for authentication or identification.
    /// Example: `{"x-api-key": "sk-xxx"}`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_headers: Option<Map<String, Value>>,
}

fn offering_thinking_protocol(
    quirks: &QuirksData,
    provider: &str,
    base: &str,
    model: &str,
) -> ThinkingProtocol {
    quirks.thinking_protocol.unwrap_or_else(|| {
        model_thinking_protocol(quirks.inference_protocol, provider, base, model)
    })
}

fn model_thinking_protocol(
    inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    provider: &str,
    base: &str,
    model: &str,
) -> ThinkingProtocol {
    if inference_protocol.unwrap_or_else(|| astra_core::model_wire::llm_provider_protocol(provider))
        == astra_core::model_wire::LlmProviderProtocol::OpenAiResponses
    {
        ThinkingProtocol::ResponsesReasoning
    } else {
        canonical_thinking_protocol(provider, base, model)
    }
}

fn user_model_inference_protocol(
    row: &sqlx::mysql::MySqlRow,
) -> Result<Option<astra_core::model_wire::LlmProviderProtocol>, String> {
    row.try_get::<Option<String>, _>("inference_protocol")
        .map_err(|error| error.to_string())?
        .map(|value| {
            serde_json::from_value(Value::String(value)).map_err(|error| error.to_string())
        })
        .transpose()
}

fn user_model_reasoning_history(
    row: &sqlx::mysql::MySqlRow,
) -> Result<Option<astra_core::model_wire::responses::ReasoningHistory>, String> {
    row.try_get::<Option<String>, _>("responses_reasoning_history")
        .map_err(|error| error.to_string())?
        .map(|value| {
            serde_json::from_value(Value::String(value)).map_err(|error| error.to_string())
        })
        .transpose()
}

fn declared_reasoning_capability(quirks: &QuirksData) -> Option<ThinkingCapability> {
    quirks.supported_reasoning_efforts.as_ref().map(|efforts| {
        if efforts.iter().any(|effort| effort == "none") {
            ThinkingCapability::Both
        } else {
            ThinkingCapability::EffortOnly
        }
    })
}

fn unchanged_probe_endpoint(provider: &str, stored: Option<&str>, supplied: &str) -> bool {
    match stored {
        Some(stored) => stored == supplied,
        None => provider == "openai" && supplied == "https://api.openai.com/v1",
    }
}

fn validate_inference_config(provider: &str, quirks: &QuirksData) -> Result<(), String> {
    use astra_core::model_wire::{LlmProviderProtocol, llm_provider_protocol};
    let default = llm_provider_protocol(provider);
    if quirks.responses_reasoning_history.is_some()
        && quirks.inference_protocol != Some(LlmProviderProtocol::OpenAiResponses)
    {
        return Err("Responses reasoning history requires the Responses protocol".into());
    }
    if quirks.supported_reasoning_efforts.is_some()
        && quirks.inference_protocol != Some(LlmProviderProtocol::OpenAiResponses)
    {
        return Err("Reasoning effort declarations require the Responses protocol".into());
    }
    if let Some(protocol) = quirks.inference_protocol
        && protocol != default
        && !(protocol == LlmProviderProtocol::OpenAiResponses
            && default == LlmProviderProtocol::OpenAiCompatible)
    {
        return Err("Inference protocol is incompatible with the selected provider".into());
    }
    if quirks.inference_protocol == Some(LlmProviderProtocol::OpenAiResponses) {
        if let Some(efforts) = &quirks.supported_reasoning_efforts {
            let mut unique = std::collections::HashSet::new();
            if efforts.is_empty()
                || efforts.iter().all(|effort| effort == "none")
                || efforts.iter().any(|effort| {
                    !ThinkingProtocol::supports_responses_effort(effort)
                        || effort == "minimal"
                        || !unique.insert(effort)
                })
            {
                return Err("Responses reasoning efforts must be a nonempty list of distinct supported values".into());
            }
        }
        if quirks
            .thinking_protocol
            .is_some_and(|protocol| protocol != ThinkingProtocol::ResponsesReasoning)
        {
            return Err("Responses requires the Responses reasoning protocol".into());
        }
        if quirks.fixed_temperature.is_some()
            || quirks
                .request_body_overrides
                .as_ref()
                .is_some_and(|values| !values.is_empty())
        {
            return Err("This model configuration cannot use fixed temperature or request-body overrides with Responses".into());
        }
        if quirks
            .prompt_cache_capability
            .as_ref()
            .is_some_and(|capability| {
                matches!(
                    capability.protocol,
                    PromptCacheProtocolData::MarkerExplicit
                        | PromptCacheProtocolData::BedrockCachePoint
                )
            })
        {
            return Err("Responses does not support marker-based prompt caching".into());
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PromptCacheProtocolData {
    MarkerExplicit,
    BedrockCachePoint,
    #[serde(rename = "openai_auto_prefix")]
    OpenAiAutoPrefix,
    StrictHistoryMatch,
    None,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PromptCacheVolatilePlacementData {
    MarkerIsolated,
    TailSuffix,
    TailAfterUser,
    AppendOnlyUserTail,
    CurrentUserOnly,
    Free,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PromptCacheVolatileDeliveryData {
    #[default]
    All,
    RequiredOnly,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PromptCacheReuseScopeData {
    ConversationTurns,
    IntraTurnRounds,
}

impl PromptCacheReuseScopeData {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConversationTurns => "conversation_turns",
            Self::IntraTurnRounds => "intra_turn_rounds",
        }
    }

    #[must_use]
    pub fn supports(self, required: Self) -> bool {
        match (self, required) {
            (Self::ConversationTurns, _) => true,
            (Self::IntraTurnRounds, Self::IntraTurnRounds) => true,
            (Self::IntraTurnRounds, Self::ConversationTurns) => false,
        }
    }
}

const PROMPT_CACHE_CAPABILITY_SCHEMA_VERSION: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PromptCacheCapabilityData {
    pub protocol: PromptCacheProtocolData,
    pub volatile_placement: PromptCacheVolatilePlacementData,
    /// Total delivery policy after deserialization. New serializations always
    /// write this field. Legacy payload migration happens only in the custom
    /// deserializer below, never in runtime placement decisions.
    pub volatile_delivery: PromptCacheVolatileDeliveryData,
    pub reuse_scope: Option<PromptCacheReuseScopeData>,
}

impl Serialize for PromptCacheCapabilityData {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if matches!(
            self.volatile_placement,
            PromptCacheVolatilePlacementData::TailAfterUser
        ) && !matches!(self.protocol, PromptCacheProtocolData::OpenAiAutoPrefix)
        {
            return Err(serde::ser::Error::custom(
                "tail_after_user requires openai_auto_prefix",
            ));
        }
        if matches!(
            self.volatile_placement,
            PromptCacheVolatilePlacementData::AppendOnlyUserTail
        ) && !matches!(
            self.protocol,
            PromptCacheProtocolData::OpenAiAutoPrefix | PromptCacheProtocolData::StrictHistoryMatch
        ) {
            return Err(serde::ser::Error::custom(
                "append_only_user_tail requires a prefix or strict-history cache protocol",
            ));
        }
        let mut state = serializer.serialize_struct(
            "PromptCacheCapabilityData",
            4 + usize::from(self.reuse_scope.is_some()),
        )?;
        state.serialize_field("schema_version", &PROMPT_CACHE_CAPABILITY_SCHEMA_VERSION)?;
        state.serialize_field("protocol", &self.protocol)?;
        state.serialize_field("volatile_placement", &self.volatile_placement)?;
        state.serialize_field("volatile_delivery", &self.volatile_delivery)?;
        if let Some(reuse_scope) = self.reuse_scope {
            state.serialize_field("reuse_scope", &reuse_scope)?;
        }
        state.end()
    }
}

impl<'de> Deserialize<'de> for PromptCacheCapabilityData {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct WireCapability {
            #[serde(default)]
            schema_version: Option<u8>,
            protocol: PromptCacheProtocolData,
            volatile_placement: PromptCacheVolatilePlacementData,
            #[serde(default)]
            volatile_delivery: Option<PromptCacheVolatileDeliveryData>,
            #[serde(default)]
            reuse_scope: Option<PromptCacheReuseScopeData>,
        }

        let wire = WireCapability::deserialize(deserializer)?;
        if matches!(
            wire.volatile_placement,
            PromptCacheVolatilePlacementData::TailAfterUser
        ) && !matches!(wire.protocol, PromptCacheProtocolData::OpenAiAutoPrefix)
        {
            return Err(serde::de::Error::custom(
                "tail_after_user requires openai_auto_prefix",
            ));
        }
        if let Some(schema_version) = wire.schema_version
            && schema_version != PROMPT_CACHE_CAPABILITY_SCHEMA_VERSION
        {
            return Err(serde::de::Error::custom(format!(
                "unsupported prompt-cache capability schema version {schema_version}; expected {PROMPT_CACHE_CAPABILITY_SCHEMA_VERSION}"
            )));
        }
        let volatile_delivery = match (wire.schema_version, wire.volatile_delivery) {
            (_, Some(delivery)) => delivery,
            (Some(_), None) => {
                return Err(serde::de::Error::missing_field("volatile_delivery"));
            }
            // Before the delivery axis existed, every admitted volatile block
            // was delivered. The neutral legacy meaning is therefore `all`.
            // Placement cannot determine delivery: a65 also serialized an
            // explicit `all` by omitting this field, so guessing from shape
            // would irreversibly rewrite valid data.
            (None, None) => PromptCacheVolatileDeliveryData::All,
        };
        if matches!(
            wire.volatile_placement,
            PromptCacheVolatilePlacementData::AppendOnlyUserTail
        ) && !matches!(
            wire.protocol,
            PromptCacheProtocolData::OpenAiAutoPrefix | PromptCacheProtocolData::StrictHistoryMatch
        ) {
            return Err(serde::de::Error::custom(
                "append_only_user_tail requires a prefix or strict-history cache protocol",
            ));
        }
        Ok(Self {
            protocol: wire.protocol,
            volatile_placement: wire.volatile_placement,
            volatile_delivery,
            reuse_scope: wire.reuse_scope,
        })
    }
}

#[derive(Debug, Deserialize)]
struct ModelsYamlPromptCacheEntry {
    name: String,
    #[serde(default)]
    prompt_cache_capability: Option<PromptCacheCapabilityData>,
    #[serde(default)]
    quirks: Option<ModelsYamlPromptCacheQuirks>,
}

#[derive(Debug, Default, Deserialize)]
struct ModelsYamlPromptCacheQuirks {
    #[serde(default)]
    prompt_cache_capability: Option<PromptCacheCapabilityData>,
}

#[derive(Clone, PartialEq)]
pub struct ModelCreateRequestData {
    pub name: String,
    pub provider: String,
    pub api_key: String,
    pub base_url: Option<String>,
    pub description: Option<String>,
    pub context_window: Option<i32>,
    pub max_completion_tokens: Option<i32>,
    pub input_modalities: Vec<String>,
    pub output_modalities: Vec<String>,
    pub supported_parameters: Vec<String>,
    pub pricing: Option<ConfiguredPricingData>,
    pub architecture: Option<String>,
    pub tags: Vec<String>,
    pub quirks: Option<QuirksData>,
}

impl std::fmt::Debug for ModelCreateRequestData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelCreateRequestData")
            .field("name", &self.name)
            .field("provider", &self.provider)
            .field("api_key", &"<redacted>")
            .field("base_url", &self.base_url)
            .field("description", &self.description)
            .field("context_window", &self.context_window)
            .field("max_completion_tokens", &self.max_completion_tokens)
            .field("input_modalities", &self.input_modalities)
            .field("output_modalities", &self.output_modalities)
            .field("supported_parameters", &self.supported_parameters)
            .field("pricing", &self.pricing)
            .field("architecture", &self.architecture)
            .field("tags", &self.tags)
            .field("quirks", &self.quirks)
            .finish()
    }
}

#[derive(Clone, PartialEq)]
pub struct ModelUpdateRequestData {
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    pub provider: Option<String>,
    pub description: Option<String>,
    pub context_window: Option<i32>,
    pub max_completion_tokens: Option<i32>,
    pub input_modalities: Option<Vec<String>>,
    pub output_modalities: Option<Vec<String>>,
    pub supported_parameters: Option<Vec<String>>,
    pub pricing: Option<ConfiguredPricingData>,
    pub architecture: Option<String>,
    pub tags: Option<Vec<String>>,
    pub is_active: Option<bool>,
    pub quirks: Option<QuirksData>,
}

impl std::fmt::Debug for ModelUpdateRequestData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelUpdateRequestData")
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("base_url", &self.base_url)
            .field("provider", &self.provider)
            .field("description", &self.description)
            .field("context_window", &self.context_window)
            .field("max_completion_tokens", &self.max_completion_tokens)
            .field("input_modalities", &self.input_modalities)
            .field("output_modalities", &self.output_modalities)
            .field("supported_parameters", &self.supported_parameters)
            .field("pricing", &self.pricing)
            .field("architecture", &self.architecture)
            .field("tags", &self.tags)
            .field("is_active", &self.is_active)
            .field("quirks", &self.quirks)
            .finish()
    }
}

/// Thinking capability of a model, determined by provider-aware probe.
///
/// Derived from a current configuration-bound `thinking_probe_json` observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingCapability {
    /// Model supports Normal (off) and Thinking modes — suppression works.
    /// Adaptive picker: Normal / Thinking (Low) / Thinking (High) / Thinking (Max).
    /// Examples: Bedrock Claude, DashScope Qwen-Plus, GLM-5.1.
    Both,
    /// Model always thinks but supports provider-specific effort control.
    /// Cannot be turned off completely — no "Normal" option.
    /// Adaptive picker: Thinking (Low) / Thinking (High) / Thinking (Max).
    /// Examples: DeepSeek V4.
    EffortOnly,
    /// Model always thinks, no control at all.
    /// No picker shown.
    /// Examples: MiniMax M2.5.
    NativeOnly,
    /// Model does not support thinking.
    /// No picker shown.
    /// Examples: qwen-flash, qwen2.5-3b-instruct.
    None,
}

impl ThinkingCapability {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Both => "both",
            Self::EffortOnly => "effort_only",
            Self::NativeOnly => "native_only",
            Self::None => "none",
        }
    }
}

/// Result of the two-phase thinking behavior probe.
///
/// Returned from a configuration-bound persisted observation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingProbeResult {
    pub capability: ThinkingCapability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub struct ModelRecord {
    pub model_id: String,
    pub name: String,
    pub provider: String,
    pub base_url: Option<String>,
    pub description: Option<String>,
    pub is_active: bool,
    pub context_window: i32,
    pub max_completion_tokens: Option<i32>,
    pub input_modalities: Vec<String>,
    pub output_modalities: Vec<String>,
    pub supported_parameters: Vec<String>,
    pub pricing: PricingData,
    pub architecture: Option<String>,
    pub tags: Vec<String>,
    pub quirks: QuirksData,
    pub connectivity: Option<String>,
    pub thinking_capability: Option<ThinkingCapability>,
    pub thinking_probe: Option<ThinkingProbeResult>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ModelListItem {
    /// Whether this Offering accepts native image content parts.
    pub supports_image_input: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supported_reasoning_efforts: Option<Vec<String>>,
    pub thinking_protocol: Option<ThinkingProtocol>,
    pub offering_id: String,
    pub access_id: String,
    pub access_kind: ModelAccessKind,
    pub access_label: String,
    pub execution_placement: ModelExecutionPlacement,
    pub name: String,
    pub provider: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub context_window: i32,
    pub max_completion_tokens: Option<i32>,
    pub architecture: Option<String>,
    pub thinking_capability: Option<ThinkingCapability>,
    pub pricing: Option<ModelCatalogPricing>,
}

/// Apply purpose eligibility to the complete catalog before pagination,
/// revision, defaults and Model Access counts are computed.
pub fn model_catalog_for_purpose(
    mut items: Vec<ModelListItem>,
    purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
) -> Vec<ModelListItem> {
    use astra_core::model_wire::purpose::ModelCatalogPurpose;
    items.retain(|item| {
        (purpose == ModelCatalogPurpose::All || item.is_active)
            && purpose.supports_provider(&item.provider)
    });
    items
}

pub fn validate_model_execution_purpose(
    execution: &AdmittedModelExecution,
    purpose: astra_core::model_wire::purpose::ModelRequestPurpose,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if !purpose.supported_by(&execution.provider) {
        return Err(astra_core::error_response_coded(
            StatusCode::BAD_REQUEST,
            "Selected Offering does not support the requested inference purpose",
            "model_purpose_unsupported",
        ));
    }
    Ok(())
}

/// Stable seek cursor for the model catalog.
///
/// The tuple is ordered lexicographically by provider, local model name, and
/// durable model id.  The id is the final tie-breaker because model names are
/// only unique within a provider.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelListCursor {
    pub provider: String,
    pub model_name: String,
    pub model_id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ModelListPage {
    pub items: Vec<ModelListItem>,
    pub next_cursor: Option<ModelListCursor>,
    pub limit: u32,
    pub total: u32,
}

/// Wire envelope shared by every model-catalog consumer. The catalog is a
/// seek-paginated projection; clients must follow `next_cursor` until it is
/// absent instead of treating one response as the complete registry.
// Read-only observation: additive metadata does not authorize execution.
// Required fields and typed enum values remain strictly decoded.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelListPageResponse {
    pub items: Vec<ModelListItemResponse>,
    pub next_cursor: Option<ModelListCursor>,
    pub limit: u32,
    pub total: u32,
    pub catalog_revision: String,
}

/// Stable revision for the complete effective catalog, independent of which
/// page was requested. It is deliberately based on the canonical sorted
/// Offering projection rather than page-local transport fields.
pub fn model_catalog_revision(items: &[ModelListItem]) -> String {
    let mut canonical = items.to_vec();
    sort_model_list_items(&mut canonical);
    let bytes = serde_json::to_vec(&canonical).expect("ModelListItem is serializable");
    format!("sha256:{:x}", Sha256::digest(bytes))
}

/// Secret key used for Responses continuation identities.
#[derive(Clone, PartialEq)]
pub struct ResponseScopeKey(String);

impl ResponseScopeKey {
    /// Derive a secret continuation key for a model's stable local name.
    #[must_use]
    pub fn for_model(encryptor: &FernetTokenEncryptor, model_name: &str) -> Self {
        Self(encryptor.keyed_digest("astra.responses.scope-key.v1", model_name))
    }
}

impl std::fmt::Debug for ResponseScopeKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Decrypted credentials for the active (or preferred) row in `infra_llm_models`.
///
/// `Debug` is implemented manually to keep `api_key` out of any log line —
/// any future `tracing::debug!(?model)` would otherwise leak the raw key.
#[derive(Clone, PartialEq)]
pub struct ResolvedActiveLlmModel {
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    /// Secret, domain-separated key used to bind Responses continuations.
    /// Like `api_key`, this is execution material and must not be logged or serialized.
    pub response_scope_key: Option<ResponseScopeKey>,
    pub supported_reasoning_efforts: Option<Vec<String>>,
    pub price_snapshot: Option<InferencePriceSnapshot>,
    /// Local model name used for routing, telemetry, and capture-file labels.
    /// Unique per row.
    pub model_name: String,
    /// Optional literal name to send in the upstream LLM `model` field.
    /// `None` means the upstream receives `model_name` verbatim.
    ///
    /// Callers building an outbound request MUST read this via
    /// [`ResolvedActiveLlmModel::upstream_model_name`] so the alias
    /// contract is honored.
    pub wire_model_name: Option<String>,
    pub api_key: String,
    pub base_url: String,
    pub provider: String,
    pub tags: Vec<String>,
    pub request_body_overrides: Option<Map<String, Value>>,
    /// Mode-independent fixed temperature declared by the admitted Offering.
    ///
    /// `None` means the endpoint owns its default. Models whose required
    /// temperature varies with thinking mode cannot use this scalar contract.
    pub fixed_temperature: Option<f64>,
    pub thinking_protocol: Option<astra_core::model_wire::thinking::ThinkingProtocol>,
    pub prompt_cache_capability: Option<PromptCacheCapabilityData>,
    /// Probe-determined thinking capability. NULL if unprobed.
    pub thinking_capability: Option<ThinkingCapability>,
    /// Context window size from model config (`.models.yaml` or DB).
    /// `None` means use the generic documented fallback policy.
    pub context_window: Option<u32>,
    /// Maximum completion size declared by the model catalog.
    ///
    /// This is execution metadata, not a per-request choice. Context-window
    /// policy uses it to reserve output space without guessing from a model
    /// name or from the raw window size.
    pub max_completion_tokens: Option<u32>,
    /// Custom headers to send with every LLM request (not just probes).
    pub request_headers: Option<Map<String, Value>>,
}

/// An effective Offering resolved to the concrete active model used by the
/// current Server implementation.
///
/// Phase 0 intentionally reuses the durable `infra_llm_models.model_id` as the
/// Offering identity. Callers must select by this identity; model names and
/// aliases remain internal display/provider facts and cannot choose a route.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedModelOffering {
    pub offering_id: String,
    pub model: ResolvedActiveLlmModel,
}

/// Product-level source that owns access to an admitted model route.
///
/// This is intentionally independent from provider identity. A provider model
/// can be exposed through personal Cloud, a Workspace, a local device, or a
/// self-hosted deployment without changing the agent runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelAccessKind {
    AstraCloud,
    CloudByok,
    Workspace,
    ThisDevice,
    SelfHosted,
}

/// Non-secret identity of the authorized Offering source, distinct from its
/// provider transport. Provider-runtime gateways retain this catalog
/// provenance rather than substituting protocol-derived `provider` or the
/// endpoint's default access kind.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedModelSourceIdentity {
    pub provider: String,
    pub access_label: String,
}

/// One declaration policy shared by catalog display and server-default run
/// admission. No source is inferred from a model name or an API credential.
pub fn server_model_access_declarations(
    allows_deployment: bool,
    kinds: impl IntoIterator<Item = ModelAccessKind>,
) -> Vec<DeclaredModelAccess> {
    let kinds: BTreeSet<_> = kinds.into_iter().collect();
    let mut declared = Vec::new();
    let mut add = |id: &str, kind: ModelAccessKind| {
        declared.push(DeclaredModelAccess {
            id: id.into(),
            label: kind.source_label().into(),
            kind,
            execution_placement: ModelExecutionPlacement::Server,
            availability: ModelAccessAvailability::Ready,
        })
    };
    if allows_deployment {
        add("self-hosted", ModelAccessKind::SelfHosted);
    }
    if kinds.contains(&ModelAccessKind::AstraCloud) {
        add("genesis", ModelAccessKind::AstraCloud);
    }
    if kinds.contains(&ModelAccessKind::CloudByok)
        || !allows_deployment && !kinds.contains(&ModelAccessKind::AstraCloud)
    {
        add("cloud-byok", ModelAccessKind::CloudByok);
    }
    declared
}

/// Connection identities are opaque catalog IDs; the frozen access-kind and
/// response schemas remain unchanged for existing clients.
pub fn server_model_access_declarations_for_models(
    allows_deployment: bool,
    device_inventory_unavailable: bool,
    models: &[ModelListItem],
) -> Vec<DeclaredModelAccess> {
    let mut result = server_model_access_declarations(
        allows_deployment,
        models.iter().map(|item| item.access_kind),
    );
    if device_inventory_unavailable {
        result.push(DeclaredModelAccess {
            id: "personal-runner-inventory".into(),
            kind: ModelAccessKind::ThisDevice,
            label: crate::runner_model_bindings::RUNNER_MODEL_ACCESS_LABEL.into(),
            execution_placement: ModelExecutionPlacement::Edge,
            availability: ModelAccessAvailability::Unavailable {
                reason: ModelAccessReason::ConnectionUnavailable,
                retry_after_seconds: None,
            },
        });
    }
    let mut seen: BTreeSet<String> = result.iter().map(|item| item.id.clone()).collect();
    for model in models {
        if seen.insert(model.access_id.clone()) {
            result.push(DeclaredModelAccess {
                id: model.access_id.clone(),
                kind: model.access_kind,
                label: model.access_label.clone(),
                execution_placement: model.execution_placement,
                availability: ModelAccessAvailability::Ready,
            });
        }
    }
    result
}

impl ModelAccessKind {
    /// Stable display/source qualifier used by the authorized model catalog.
    #[must_use]
    pub fn source_label(self) -> &'static str {
        match self {
            Self::AstraCloud => "Genesis",
            Self::CloudByok => "Cloud BYOK",
            Self::Workspace => "Workspace",
            Self::ThisDevice => "This device",
            Self::SelfHosted => "Self-hosted",
        }
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AstraCloud => "astra_cloud",
            Self::CloudByok => "cloud_byok",
            Self::Workspace => "workspace",
            Self::ThisDevice => "this_device",
            Self::SelfHosted => "self_hosted",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelExecutionPlacement {
    Server,
    Edge,
}

/// Versioned error contract negotiated only for the trusted MOI runtime model
/// gateway. Ordinary provider routes must not set this header: their response
/// bodies remain untrusted diagnostics and continue to be redacted by the LLM
/// transport boundary.
pub const MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER: &str = "x-moi-model-gateway-error-contract";
pub const MOI_MODEL_GATEWAY_ERROR_CONTRACT_V1: &str = "v1";
pub const MOI_MODEL_GATEWAY_ERROR_SOURCE: &str = "moi_model_gateway";

/// Return whether a machine-readable MOI model gateway field is safe to
/// propagate through Astra's public run-event contract.
#[must_use]
pub fn is_safe_moi_model_gateway_error_code(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// Bounded provider response evidence and negotiated gateway recovery facts.
/// Provider bodies and arbitrary classified-error details never enter this value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelErrorMetadata {
    source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    retryable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    action: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_failure_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_delivery: Option<astra_core::error_kind::StreamDeliveryEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_diagnostic: Option<astra_core::error_kind::ProviderStreamDiagnostic>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery_block: Option<astra_core::error_kind::ProviderRecoveryBlock>,
}

impl ModelErrorMetadata {
    const RECOVERY_SOURCE: &'static str = "provider_recovery";
    const PROVIDER_RESPONSE_SOURCE: &'static str = "provider_response";

    pub fn from_error(error: &astra_core::ClassifiedError) -> Option<Self> {
        let details: serde_json::Value =
            serde_json::from_str(error.details_json.as_deref()?).ok()?;
        if details["source"].as_str() != Some(MOI_MODEL_GATEWAY_ERROR_SOURCE)
            && details["provider_response_observed"].as_bool() != Some(true)
        {
            if !error.kind.allows_provider_recovery() {
                return None;
            }
            return Self::recovery_only(details.as_object()?);
        }
        Self::from_details(details.as_object()?)
    }

    // A local deadline or disconnect may precede any provider response. Preserve the
    // decision without inventing HTTP evidence or forwarding raw details.
    fn recovery_only(details: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        Some(Self {
            source: Self::RECOVERY_SOURCE.into(),
            recovery_block: Some(astra_core::error_kind::ProviderRecoveryBlock::from_details(
                details,
            )?),
            retryable: None,
            action: None,
            http_status: None,
            provider_http_status: None,
            provider_request_id: None,
            stream_failure_reason: details
                .get("stream_failure_reason")
                .and_then(serde_json::Value::as_str)
                .filter(|reason| astra_core::error_kind::is_pre_header_failure(reason))
                .map(str::to_owned),
            stream_delivery: None,
            provider_diagnostic: None,
        })
    }

    pub fn from_details(details: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        use serde_json::Value;
        let source = details.get("source").and_then(Value::as_str);
        if source == Some(Self::RECOVERY_SOURCE) {
            return Self::recovery_only(details);
        }
        let gateway = source == Some(MOI_MODEL_GATEWAY_ERROR_SOURCE);
        let observed = details
            .get("provider_response_observed")
            .and_then(Value::as_bool)
            == Some(true);
        if !gateway && !observed && source != Some(Self::PROVIDER_RESPONSE_SOURCE) {
            return None;
        }
        let provider_value = |public_key: &str, internal_key: &str| {
            details.get(public_key).or(if observed {
                details.get(internal_key)
            } else {
                None
            })
        };
        Some(Self {
            source: if gateway {
                MOI_MODEL_GATEWAY_ERROR_SOURCE
            } else {
                Self::PROVIDER_RESPONSE_SOURCE
            }
            .into(),
            retryable: details
                .get("retryable")
                .and_then(Value::as_bool)
                .filter(|_| gateway),
            action: details
                .get("action")
                .and_then(Value::as_str)
                .filter(|value| gateway && is_safe_moi_model_gateway_error_code(value))
                .map(str::to_owned),
            http_status: details
                .get("http_status")
                .and_then(Value::as_u64)
                .filter(|status| gateway && (400..=599).contains(status))
                .map(|status| status as u16),
            provider_http_status: provider_value("provider_http_status", "http_status")
                .and_then(Value::as_u64)
                .filter(|status| (100..=599).contains(status))
                .map(|status| status as u16),
            provider_request_id: provider_value("provider_request_id", "request_id")
                .and_then(Value::as_str)
                .and_then(astra_core::validated_llm_provider_request_id),
            recovery_block: astra_core::error_kind::ProviderRecoveryBlock::from_details(details),
            stream_delivery: details
                .get("stream_delivery")
                .and_then(astra_core::error_kind::StreamDeliveryEvidence::from_value),
            provider_diagnostic: details
                .get("provider_diagnostic")
                .and_then(astra_core::error_kind::ProviderStreamDiagnostic::from_value),
            stream_failure_reason: details
                .get("stream_failure_reason")
                .and_then(Value::as_str)
                .and_then(astra_core::error_kind::validated_stream_failure_reason)
                .filter(|reason| !astra_core::error_kind::is_pre_header_failure(reason))
                .map(str::to_owned),
        })
    }

    /// Stored receipts must validate rather than sanitize corrupt recovery facts.
    pub fn validate(&self) -> Result<(), &'static str> {
        if !matches!(
            self.source.as_str(),
            MOI_MODEL_GATEWAY_ERROR_SOURCE | Self::PROVIDER_RESPONSE_SOURCE | Self::RECOVERY_SOURCE
        ) || (self.source == Self::RECOVERY_SOURCE
            && (self.recovery_block.is_none()
                || self.provider_http_status.is_some()
                || self.provider_request_id.is_some()
                || self
                    .stream_failure_reason
                    .as_deref()
                    .is_some_and(|reason| !astra_core::error_kind::is_pre_header_failure(reason))
                || self.stream_delivery.is_some()
                || self.provider_diagnostic.is_some()))
            || self
                .provider_diagnostic
                .as_ref()
                .is_some_and(|d| !d.is_valid())
            || (self.source != MOI_MODEL_GATEWAY_ERROR_SOURCE
                && (self.retryable.is_some()
                    || self.action.is_some()
                    || self.http_status.is_some()))
            || self
                .action
                .as_deref()
                .is_some_and(|action| !is_safe_moi_model_gateway_error_code(action))
            || self
                .http_status
                .is_some_and(|status| !(400..=599).contains(&status))
            || self
                .provider_http_status
                .is_some_and(|status| !(100..=599).contains(&status))
            || self.provider_request_id.as_deref().is_some_and(|id| {
                astra_core::validated_llm_provider_request_id(id).as_deref() != Some(id)
            })
            || (self.source != Self::RECOVERY_SOURCE
                && self
                    .stream_failure_reason
                    .as_deref()
                    .is_some_and(astra_core::error_kind::is_pre_header_failure))
            || self.stream_failure_reason.as_deref().is_some_and(|reason| {
                astra_core::error_kind::validated_stream_failure_reason(reason).is_none()
            })
        {
            return Err("invalid model error metadata");
        }
        Ok(())
    }

    pub fn wire_fields(&self) -> serde_json::Map<String, serde_json::Value> {
        use serde_json::Value;
        let mut fields =
            serde_json::Map::from_iter([("source".into(), Value::String(self.source.clone()))]);
        if let Some(retryable) = self.retryable {
            fields.insert("retryable".into(), retryable.into());
        }
        if let Some(action) = &self.action {
            fields.insert("action".into(), action.clone().into());
        }
        if let Some(status) = self.http_status {
            fields.insert("http_status".into(), status.into());
        }
        if let Some(status) = self.provider_http_status {
            fields.insert("provider_http_status".into(), status.into());
        }
        if let Some(request_id) = &self.provider_request_id {
            fields.insert("provider_request_id".into(), request_id.clone().into());
        }
        if let Some(block) = self.recovery_block {
            fields.insert("recovery_block".into(), serde_json::json!(block));
        }
        if let Some(delivery) = self.stream_delivery {
            fields.insert("stream_delivery".into(), serde_json::json!(delivery));
        }
        if let Some(diagnostic) = &self.provider_diagnostic {
            fields.insert("provider_diagnostic".into(), serde_json::json!(diagnostic));
        }
        if let Some(reason) = &self.stream_failure_reason {
            fields.insert("stream_failure_reason".into(), reason.clone().into());
        }
        fields
    }
}

impl ModelExecutionPlacement {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::Edge => "edge",
        }
    }
}

/// Exact effort controls declared by an authenticated model gateway owner.
/// This contract describes the gateway wire, not its downstream provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeModelReasoningControl {
    pub protocol: ThinkingProtocol,
    pub supported_efforts: Vec<String>,
}

impl RuntimeModelReasoningControl {
    const EFFORTS: [&'static str; 4] = ["low", "medium", "high", "max"];

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.protocol != ThinkingProtocol::ReasoningEffort || self.supported_efforts.is_empty() {
            return Err(
                "model gateway reasoning control requires an effort protocol and supported efforts",
            );
        }
        for (index, effort) in self.supported_efforts.iter().enumerate() {
            if !Self::EFFORTS.contains(&effort.as_str())
                || self.supported_efforts[..index].contains(effort)
            {
                return Err(
                    "model gateway supported reasoning efforts must be unique low/medium/high/max values",
                );
            }
        }
        Ok(())
    }
}

/// Non-serializable execution material produced once at the trusted model
/// admission boundary and consumed by every inference surface.
///
/// Credentials are normalized for execution. The optional source identity is
/// non-secret provenance used only to preserve and validate the selected
/// Offering; inference adapters never branch on it.
#[derive(Clone, PartialEq)]
pub struct AdmittedModelExecution {
    /// Whether the admitted Offering accepts native image content parts.
    pub supports_image_input: bool,
    /// Server-only provenance bound to this admitted Genesis execution.
    pub usage_attestation: Option<GenesisUsageAttestation>,
    /// Explicit device transport material. A device route must never fall
    /// through to the Server's HTTP client, including auxiliary inference.
    pub device_binding: Option<crate::runner_model_bindings::ResolvedRunnerModelBinding>,
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    pub response_scope: Option<String>,
    pub subscription: Option<crate::chatgpt::ExecutionCredential>,
    /// Completion time of the trusted admission that produced this material.
    /// Cloning or installing it in another execution must not renew the grant.
    pub admitted_at: Instant,
    pub price_snapshot: Option<InferencePriceSnapshot>,
    pub offering_id: String,
    pub source_identity: Option<ResolvedModelSourceIdentity>,
    pub access_kind: ModelAccessKind,
    pub execution_placement: ModelExecutionPlacement,
    pub model_name: String,
    pub wire_model_name: Option<String>,
    pub api_key: String,
    pub base_url: String,
    pub provider: String,
    pub cache_capability: Option<PromptCacheCapabilityData>,
    /// Probe-derived reasoning control contract. Inference adapters use this
    /// capability fact rather than model-name heuristics when selecting a
    /// bounded auxiliary reasoning policy.
    pub thinking_capability: Option<ThinkingCapability>,
    /// Mode-independent fixed temperature carried from Offering admission.
    pub fixed_temperature: Option<f64>,
    /// Exact gateway-declared effort inventory, when the route supplies one.
    pub supported_reasoning_efforts: Option<Vec<String>>,
    pub thinking_protocol: Option<astra_core::model_wire::thinking::ThinkingProtocol>,
    pub request_body_overrides: Option<Map<String, Value>>,
    pub context_window: Option<u32>,
    pub max_completion_tokens: Option<u32>,
    pub header_overrides: HashMap<String, String>,
    pub completions_url_override: Option<String>,
    pub request_timeout_ms: Option<u64>,
}

fn response_scope(
    model: &AdmittedModelExecution,
    key: &ResponseScopeKey,
) -> Result<String, String> {
    // Build, but never send, a request so URL-embedded credentials use the
    // same normalization and Basic authentication rules as the transport.
    static CLIENT: LazyLock<Result<reqwest::Client, reqwest::Error>> = LazyLock::new(|| {
        reqwest::Client::builder()
            .no_proxy()
            .tls_built_in_root_certs(false)
            .build()
    });
    let client = CLIENT
        .as_ref()
        .map_err(|_| "model Responses endpoint is unavailable".to_string())?;
    let request = client
        .post(astra_core::model_wire::responses::endpoint_url(
            &model.base_url,
        ))
        .build()
        .map_err(|_| "model Responses endpoint URL is invalid".to_string())?;
    // Reqwest converts its URL to an HTTP URI before sending; that conversion
    // also removes fragments, which are not part of the request target.
    let endpoint: axum::http::Uri = request
        .url()
        .as_str()
        .parse()
        .map_err(|_| "model Responses endpoint URL is invalid".to_string())?;
    let url_authorization: Vec<_> = request
        .headers()
        .get_all(reqwest::header::AUTHORIZATION)
        .iter()
        .map(reqwest::header::HeaderValue::as_bytes)
        .collect();
    let authorization = model
        .header_overrides
        .get("authorization")
        .cloned()
        .unwrap_or_else(|| format!("Bearer {}", model.api_key));
    let headers: BTreeMap<_, _> = model
        .header_overrides
        .iter()
        .filter(|(name, _)| *name != "authorization" && !name.starts_with("__astra_"))
        .collect();
    let input = serde_json::to_vec(&(
        &model.offering_id,
        &model.provider,
        endpoint.to_string(),
        url_authorization,
        model.upstream_model_name(),
        authorization,
        headers,
    ))
    .expect("model route identity serializes");
    let mut mac =
        Hmac::<Sha256>::new_from_slice(key.0.as_bytes()).expect("HMAC accepts any key size");
    mac.update(&input);
    // The continuation codec's `sha256:` form holds an HMAC, not a raw hash.
    Ok(format!("sha256:{:x}", mac.finalize().into_bytes()))
}

impl AdmittedModelExecution {
    /// Attach server-held provenance only to an already admitted Genesis route.
    /// This adds no inference authority and never derives a source from a PAT.
    pub fn with_genesis_usage_attestation(mut self, key: &str) -> Result<Self, &'static str> {
        if self.access_kind != ModelAccessKind::AstraCloud
            || self.execution_placement != ModelExecutionPlacement::Server
            || self.provider != "openai"
            || self.subscription.is_some()
            || self.completions_url_override.is_some()
            || !self.header_overrides.is_empty()
        {
            return Err("Genesis usage attestation requires the admitted Genesis route");
        }
        self.usage_attestation = Some(GenesisUsageAttestation::new(
            key,
            &self.base_url,
            self.upstream_model_name(),
            &self.api_key,
        )?);
        Ok(self)
    }

    /// Whether refreshed admission still refers to the same selected model.
    ///
    /// Credentials, endpoint URLs, and capability metadata may legitimately
    /// rotate while an Offering remains selected. The provider and effective
    /// upstream model name may not: changing either would silently replace the
    /// model the caller authorized for this execution.
    #[must_use]
    pub fn has_same_execution_identity(&self, other: &Self) -> bool {
        self.offering_id == other.offering_id
            && self
                .device_binding
                .as_ref()
                .map(|binding| &binding.definition.source)
                == other
                    .device_binding
                    .as_ref()
                    .map(|binding| &binding.definition.source)
            && self
                .subscription
                .as_ref()
                .map(|binding| binding.connection_id())
                == other
                    .subscription
                    .as_ref()
                    .map(|binding| binding.connection_id())
            && self.source_identity == other.source_identity
            && self.access_kind == other.access_kind
            && self.execution_placement == other.execution_placement
            && self.provider == other.provider
            && self
                .inference_protocol
                .unwrap_or_else(|| astra_core::model_wire::llm_provider_protocol(&self.provider))
                == other.inference_protocol.unwrap_or_else(|| {
                    astra_core::model_wire::llm_provider_protocol(&other.provider)
                })
            && self.upstream_model_name() == other.upstream_model_name()
    }

    /// Name sent in the provider request's `model` field.
    #[must_use]
    pub fn upstream_model_name(&self) -> &str {
        self.wire_model_name.as_deref().unwrap_or(&self.model_name)
    }

    pub fn from_offering(offering: ResolvedModelOffering) -> Result<Self, String> {
        let header_overrides = offering.model.execution_header_overrides()?;
        let scope_key = offering.model.response_scope_key.clone();
        let mut execution = Self {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            inference_protocol: offering.model.inference_protocol,
            responses_reasoning_history: offering.model.responses_reasoning_history,
            response_scope: None,
            subscription: None,
            admitted_at: Instant::now(),
            price_snapshot: offering.model.price_snapshot,
            offering_id: offering.offering_id,
            source_identity: Some(ResolvedModelSourceIdentity {
                provider: offering.model.provider.clone(),
                access_label: ModelAccessKind::SelfHosted.source_label().to_string(),
            }),
            access_kind: ModelAccessKind::SelfHosted,
            execution_placement: ModelExecutionPlacement::Server,
            model_name: offering.model.model_name,
            wire_model_name: offering.model.wire_model_name,
            api_key: offering.model.api_key,
            base_url: offering.model.base_url,
            provider: offering.model.provider,
            cache_capability: offering.model.prompt_cache_capability,
            thinking_capability: offering.model.thinking_capability,
            fixed_temperature: offering.model.fixed_temperature,
            supported_reasoning_efforts: offering.model.supported_reasoning_efforts,
            thinking_protocol: offering.model.thinking_protocol,
            request_body_overrides: offering.model.request_body_overrides,
            context_window: offering.model.context_window,
            max_completion_tokens: offering.model.max_completion_tokens,
            header_overrides,
            completions_url_override: None,
            request_timeout_ms: None,
        };
        execution.response_scope = scope_key
            .as_ref()
            .map(|key| response_scope(&execution, key))
            .transpose()?;
        Ok(execution)
    }

    pub fn from_endpoint(
        offering_id: String,
        model_name: String,
        provider: String,
        endpoint_url: String,
        authorization: String,
        timeout_ms: Option<u64>,
        context_window: u32,
    ) -> Self {
        Self {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            inference_protocol: None,
            responses_reasoning_history: None,
            response_scope: None,
            subscription: None,
            admitted_at: Instant::now(),
            price_snapshot: None,
            offering_id,
            source_identity: None,
            access_kind: ModelAccessKind::ThisDevice,
            execution_placement: ModelExecutionPlacement::Edge,
            model_name,
            wire_model_name: None,
            api_key: String::new(),
            base_url: String::new(),
            provider,
            cache_capability: None,
            thinking_capability: None,
            fixed_temperature: None,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            request_body_overrides: None,
            context_window: Some(context_window),
            max_completion_tokens: None,
            header_overrides: HashMap::from([("authorization".to_string(), authorization)]),
            completions_url_override: Some(endpoint_url),
            request_timeout_ms: timeout_ms,
        }
    }
}

impl std::fmt::Debug for AdmittedModelExecution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut header_names = self.header_overrides.keys().collect::<Vec<_>>();
        header_names.sort_unstable();
        f.debug_struct("AdmittedModelExecution")
            .field("offering_id", &self.offering_id)
            .field("access_kind", &self.access_kind)
            .field("execution_placement", &self.execution_placement)
            .field("model_name", &self.model_name)
            .field("wire_model_name", &self.wire_model_name)
            .field("provider", &self.provider)
            .field("fixed_temperature", &self.fixed_temperature)
            .field("credential_present", &!self.api_key.is_empty())
            .field("header_names", &header_names)
            .field(
                "completions_url_override_present",
                &self.completions_url_override.is_some(),
            )
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("context_window", &self.context_window)
            .field("max_completion_tokens", &self.max_completion_tokens)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelOfferingResolutionError {
    InvalidOfferingId,
    BatchTooLarge,
    NotFound {
        offering_id: String,
    },
    Inactive {
        offering_id: String,
        model_name: String,
    },
    CredentialUnavailable {
        offering_id: String,
    },
    Backend(String),
}

impl ModelOfferingResolutionError {
    fn allows_stale_cache(&self) -> bool {
        matches!(self, Self::Backend(_))
    }
}

fn model_offering_resolution_error_response(
    error: ModelOfferingResolutionError,
) -> (StatusCode, Json<ErrorResponse>) {
    let (status, code) = match &error {
        ModelOfferingResolutionError::InvalidOfferingId => {
            (StatusCode::BAD_REQUEST, "model_selection_invalid")
        }
        ModelOfferingResolutionError::BatchTooLarge => {
            (StatusCode::BAD_REQUEST, "model_admission_batch_too_large")
        }
        ModelOfferingResolutionError::NotFound { .. } => {
            (StatusCode::NOT_FOUND, "model_offering_not_found")
        }
        ModelOfferingResolutionError::Inactive { .. } => {
            (StatusCode::NOT_FOUND, "model_offering_unavailable")
        }
        ModelOfferingResolutionError::Backend(_) => {
            (StatusCode::SERVICE_UNAVAILABLE, "model_catalog_unavailable")
        }
        ModelOfferingResolutionError::CredentialUnavailable { .. } => (
            StatusCode::CONFLICT,
            "model_connection_reauthentication_required",
        ),
    };
    error_response_coded(status, error.to_string(), code)
}

impl std::fmt::Display for ModelOfferingResolutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidOfferingId => {
                f.write_str("offering_id must be an exact non-empty identifier of at most 64 bytes")
            }
            Self::BatchTooLarge => f.write_str("Too many model Offerings in one admission"),
            Self::NotFound { offering_id } => {
                write!(f, "Offering '{offering_id}' is not available")
            }
            Self::Inactive {
                offering_id,
                model_name,
            } => write!(
                f,
                "Offering '{offering_id}' for model '{model_name}' is disabled"
            ),
            Self::Backend(error) => write!(f, "Offering resolution failed: {error}"),
            Self::CredentialUnavailable { offering_id } => write!(
                f,
                "Reconnect or inspect the credential connection for Offering '{offering_id}'"
            ),
        }
    }
}

impl std::error::Error for ModelOfferingResolutionError {}

impl std::fmt::Debug for ResolvedActiveLlmModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedActiveLlmModel")
            .field("model_name", &self.model_name)
            .field("wire_model_name", &self.wire_model_name)
            .field("api_key", &"<redacted>")
            .field("base_url", &self.base_url)
            .field("provider", &self.provider)
            .field("tags", &self.tags)
            .field("request_body_overrides", &self.request_body_overrides)
            .field("fixed_temperature", &self.fixed_temperature)
            .field("prompt_cache_capability", &self.prompt_cache_capability)
            .field("thinking_capability", &self.thinking_capability)
            .field("context_window", &self.context_window)
            .field("max_completion_tokens", &self.max_completion_tokens)
            .finish()
    }
}

impl ResolvedActiveLlmModel {
    /// Name to put in the `model` field of the outbound LLM request.
    ///
    /// Returns `wire_model_name` when set (for alias rows that want to
    /// send a different upstream name than their local `model_name`),
    /// otherwise the local `model_name` unchanged.
    #[must_use]
    pub fn upstream_model_name(&self) -> &str {
        self.wire_model_name.as_deref().unwrap_or(&self.model_name)
    }

    /// Validate and normalize configured request headers for execution.
    /// Header values are intentionally required to be strings at the
    /// admission boundary; executors never reinterpret arbitrary JSON.
    pub fn execution_header_overrides(&self) -> Result<HashMap<String, String>, String> {
        normalize_model_request_headers(self.request_headers.as_ref())
    }
}

fn normalize_model_request_headers(
    headers: Option<&Map<String, Value>>,
) -> Result<HashMap<String, String>, String> {
    let mut normalized = HashMap::new();
    for (name, value) in headers.into_iter().flatten() {
        let value = value
            .as_str()
            .ok_or_else(|| format!("model request header '{name}' must contain a string value"))?;
        // Runtime metadata is not sent as an HTTP header. Preserve its exact
        // spelling so normalizing a differently cased wire header cannot turn
        // it into metadata that the transport would silently drop.
        if name.starts_with("__astra_") {
            normalized.insert(name.clone(), value.to_owned());
            continue;
        }
        let header = reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| "model request header has an invalid name".to_string())?;
        let name = header.as_str();
        if name.starts_with("__astra_") {
            return Err("model request header uses a reserved name".to_string());
        }
        reqwest::header::HeaderValue::from_str(value)
            .map_err(|_| format!("model request header '{name}' has an invalid value"))?;
        if normalized
            .insert(name.to_owned(), value.to_owned())
            .is_some()
        {
            return Err(format!(
                "model request header '{name}' is specified more than once"
            ));
        }
    }
    Ok(normalized)
}

const ACTIVE_LLM_MODEL_RESOLUTION_CACHE_TTL: Duration = Duration::from_secs(30);
const ACTIVE_LLM_MODEL_CACHE_MAX_ENTRIES: usize = 256;
const ACTIVE_LLM_MODEL_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;
const ACTIVE_LLM_MODEL_CACHE_MAX_ENTRY_BYTES: usize = 128 * 1024;
// hashbrown may grow after repeated remove/insert churn even at <=256 live
// entries. Reserve 1024 buckets (including control/structural overhead), not
// just the 512 buckets sufficient for an initially populated cache.
const ACTIVE_LLM_MODEL_CACHE_CONTAINER_BYTES: usize = ACTIVE_LLM_MODEL_CACHE_MAX_ENTRIES
    * 4
    * (std::mem::size_of::<(ActiveLlmModelCacheKey, ActiveLlmModelCacheEntry)>() + 64);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ActiveLlmModelCacheKey {
    host: String,
    port: u16,
    user: String,
    database: String,
    selector: ActiveLlmModelSelector,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ActiveLlmModelSelector {
    ModelName(String),
    OfferingId(String),
}

impl ActiveLlmModelCacheKey {
    fn new(matrixone: &MatrixOneSettings, preferred_model: &str) -> Self {
        Self::for_selector(
            matrixone,
            ActiveLlmModelSelector::ModelName(preferred_model.to_string()),
        )
    }

    fn for_offering_id(matrixone: &MatrixOneSettings, offering_id: &str) -> Self {
        Self::for_selector(
            matrixone,
            ActiveLlmModelSelector::OfferingId(offering_id.to_string()),
        )
    }

    fn for_selector(matrixone: &MatrixOneSettings, selector: ActiveLlmModelSelector) -> Self {
        Self {
            host: matrixone.host.clone(),
            port: matrixone.port,
            user: matrixone.user.clone(),
            database: matrixone.database.clone(),
            selector,
        }
    }
}

struct ActiveLlmModelCacheEntry {
    inserted_at: Instant,
    model: Arc<ResolvedActiveLlmModel>,
    bytes: usize,
}

impl ActiveLlmModelCacheEntry {
    fn new(
        key: &ActiveLlmModelCacheKey,
        model: ResolvedActiveLlmModel,
        now: Instant,
    ) -> Option<Self> {
        let bytes = active_llm_model_cache_entry_bytes(key, &model)?;
        Some(Self {
            inserted_at: now,
            model: Arc::new(model),
            bytes,
        })
    }
}

/// Conservative retained-allocation accounting, not a process RSS measurement.
/// Oversized configurations remain usable without entering the cache. Inspect
/// owned capacities before taking the global lock; never serialize credentials.
fn active_llm_model_cache_entry_bytes(
    key: &ActiveLlmModelCacheKey,
    model: &ResolvedActiveLlmModel,
) -> Option<usize> {
    fn charge(left: &mut usize, bytes: usize) -> Option<()> {
        *left = left.checked_sub(bytes)?;
        Some(())
    }
    fn object(map: &Map<String, Value>, left: &mut usize, depth: usize) -> Option<()> {
        // serde_json currently uses BTreeMap. Reserve a full node per member,
        // including small, sparsely occupied maps, rather than just JSON bytes.
        charge(left, map.len().checked_mul(1024)?)?;
        for (key, value) in map {
            charge(left, key.capacity())?;
            json(value, left, depth + 1)?;
        }
        Some(())
    }
    fn json(value: &Value, left: &mut usize, depth: usize) -> Option<()> {
        if depth > 64 {
            return None;
        }
        match value {
            Value::String(text) => charge(left, text.capacity())?,
            Value::Array(values) => {
                charge(
                    left,
                    values
                        .capacity()
                        .checked_mul(std::mem::size_of::<Value>())?,
                )?;
                for value in values {
                    json(value, left, depth + 1)?;
                }
            }
            Value::Object(map) => object(map, left, depth)?,
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
        Some(())
    }
    let mut left = ACTIVE_LLM_MODEL_CACHE_MAX_ENTRY_BYTES;
    charge(
        &mut left,
        std::mem::size_of::<(ActiveLlmModelCacheKey, ActiveLlmModelCacheEntry)>()
            + std::mem::size_of::<ResolvedActiveLlmModel>()
            + 2 * std::mem::size_of::<usize>(),
    )?;
    let selector = match &key.selector {
        ActiveLlmModelSelector::ModelName(value) | ActiveLlmModelSelector::OfferingId(value) => {
            value
        }
    };
    for value in [
        &key.host,
        &key.user,
        &key.database,
        selector,
        &model.model_name,
        &model.api_key,
        &model.base_url,
        &model.provider,
    ] {
        charge(&mut left, value.capacity())?;
    }
    if let Some(value) = &model.wire_model_name {
        charge(&mut left, value.capacity())?;
    }
    if let Some(snapshot) = &model.price_snapshot {
        let price = &snapshot.pricing;
        for value in [
            &price.currency,
            &price.unit,
            &price.source,
            &price.configuration_updated_at,
        ] {
            charge(&mut left, value.capacity())?;
        }
    }
    charge(
        &mut left,
        model
            .tags
            .capacity()
            .checked_mul(std::mem::size_of::<String>())?,
    )?;
    for tag in &model.tags {
        charge(&mut left, tag.capacity())?;
    }
    for map in [&model.request_body_overrides, &model.request_headers]
        .into_iter()
        .flatten()
    {
        object(map, &mut left, 0)?;
    }
    Some(ACTIVE_LLM_MODEL_CACHE_MAX_ENTRY_BYTES - left)
}

#[derive(Default)]
struct ActiveLlmModelResolutionCache {
    entries: HashMap<ActiveLlmModelCacheKey, ActiveLlmModelCacheEntry>,
    bytes: usize,
}

impl ActiveLlmModelResolutionCache {
    fn get_fresh(
        &self,
        key: &ActiveLlmModelCacheKey,
        now: Instant,
    ) -> Option<Arc<ResolvedActiveLlmModel>> {
        let entry = self.entries.get(key)?;
        (now.saturating_duration_since(entry.inserted_at) <= ACTIVE_LLM_MODEL_RESOLUTION_CACHE_TTL)
            .then(|| Arc::clone(&entry.model))
    }

    fn get_stale(&self, key: &ActiveLlmModelCacheKey) -> Option<Arc<ResolvedActiveLlmModel>> {
        self.entries.get(key).map(|entry| Arc::clone(&entry.model))
    }

    fn insert(&mut self, key: ActiveLlmModelCacheKey, entry: Option<ActiveLlmModelCacheEntry>) {
        // A newly resolved but uncacheable value must not leave its old value
        // available to a subsequent stale-if-DB-error lookup.
        self.remove(&key);
        let Some(entry) = entry else {
            return;
        };
        while self.entries.len() >= ACTIVE_LLM_MODEL_CACHE_MAX_ENTRIES
            || ACTIVE_LLM_MODEL_CACHE_CONTAINER_BYTES + self.bytes + entry.bytes
                > ACTIVE_LLM_MODEL_CACHE_MAX_BYTES
        {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.inserted_at)
                .map(|(key, _)| key.clone())
                .expect("bounded cache has an eviction candidate");
            self.remove(&oldest);
        }
        self.bytes += entry.bytes;
        self.entries.insert(key, entry);
    }

    fn remove(&mut self, key: &ActiveLlmModelCacheKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.bytes -= entry.bytes;
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }
}

static ACTIVE_LLM_MODEL_RESOLUTION_CACHE: LazyLock<Mutex<ActiveLlmModelResolutionCache>> =
    LazyLock::new(|| Mutex::new(ActiveLlmModelResolutionCache::default()));

/// Fixed local fill locks replace the per-key lock map. A cancelled holder or
/// waiter leaves no key behind. Cache invalidation must not replace these locks
/// and allow two concurrent fills for the same key. Colliding misses may wait;
/// cache hits never acquire a stripe. These locks confer no execution authority.
struct ActiveLlmModelResolutionFlights {
    hasher: RandomState,
    locks: [tokio::sync::Mutex<()>; 64],
}

impl Default for ActiveLlmModelResolutionFlights {
    fn default() -> Self {
        Self {
            hasher: RandomState::new(),
            locks: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
        }
    }
}

impl ActiveLlmModelResolutionFlights {
    fn for_key(&self, key: &ActiveLlmModelCacheKey) -> &tokio::sync::Mutex<()> {
        &self.locks[self.hasher.hash_one(key) as usize % self.locks.len()]
    }
}

static ACTIVE_LLM_MODEL_RESOLUTION_LOCKS: LazyLock<ActiveLlmModelResolutionFlights> =
    LazyLock::new(ActiveLlmModelResolutionFlights::default);

fn active_llm_model_resolution_cache_lookup(
    key: &ActiveLlmModelCacheKey,
) -> Option<ResolvedActiveLlmModel> {
    let model = ACTIVE_LLM_MODEL_RESOLUTION_CACHE
        .lock()
        .expect("active LLM model resolution cache lock poisoned")
        .get_fresh(key, Instant::now());
    model.map(|model| (*model).clone())
}

fn active_llm_model_resolution_cache_stale_lookup(
    key: &ActiveLlmModelCacheKey,
) -> Option<ResolvedActiveLlmModel> {
    let model = ACTIVE_LLM_MODEL_RESOLUTION_CACHE
        .lock()
        .expect("active LLM model resolution cache lock poisoned")
        .get_stale(key);
    model.map(|model| (*model).clone())
}

fn active_llm_model_resolution_cache_store(
    key: ActiveLlmModelCacheKey,
    model: ResolvedActiveLlmModel,
) {
    let entry = ActiveLlmModelCacheEntry::new(&key, model, Instant::now());
    ACTIVE_LLM_MODEL_RESOLUTION_CACHE
        .lock()
        .expect("active LLM model resolution cache lock poisoned")
        .insert(key, entry);
}

fn active_llm_model_resolution_cache_remove(key: &ActiveLlmModelCacheKey) {
    ACTIVE_LLM_MODEL_RESOLUTION_CACHE
        .lock()
        .expect("active LLM model resolution cache lock poisoned")
        .remove(key);
}

fn deployment_batch_query_error(
    matrixone: &MatrixOneSettings,
    offering_ids: &[&str],
    error: sqlx::Error,
) -> ModelOfferingResolutionError {
    for offering_id in offering_ids {
        let key = ActiveLlmModelCacheKey::for_offering_id(matrixone, offering_id);
        active_llm_model_resolution_cache_remove(&key);
    }
    ModelOfferingResolutionError::Backend(format!("DB query: {error}"))
}

fn active_llm_model_resolution_error_allows_stale_cache(error: &str) -> bool {
    classify_model_resolution_error_message(error) == ErrorKind::DatabaseError
}

pub fn invalidate_active_llm_model_resolution_cache() {
    ACTIVE_LLM_MODEL_RESOLUTION_CACHE
        .lock()
        .expect("active LLM model resolution cache lock poisoned")
        .clear();
}

fn models_yaml_path(working_dir: Option<&Path>) -> Option<PathBuf> {
    let start = match working_dir {
        Some(path) => path.to_path_buf(),
        None => std::env::current_dir().ok()?,
    };
    let start = if start.is_dir() {
        start
    } else {
        start.parent()?.to_path_buf()
    };
    start
        .ancestors()
        .map(|dir| dir.join(".models.yaml"))
        .find(|path| path.is_file())
}

#[must_use]
pub fn prompt_cache_capability_from_models_yaml(
    model_name: &str,
    working_dir: Option<&Path>,
) -> Option<PromptCacheCapabilityData> {
    let path = models_yaml_path(working_dir)?;
    let yaml = std::fs::read_to_string(path).ok()?;
    let entries: Vec<ModelsYamlPromptCacheEntry> = serde_yaml_ng::from_str(&yaml).ok()?;
    entries.into_iter().find_map(|entry| {
        if entry.name != model_name {
            return None;
        }
        entry.prompt_cache_capability.or_else(|| {
            entry
                .quirks
                .and_then(|quirks| quirks.prompt_cache_capability)
        })
    })
}

fn build_resolved_active_llm_from_row(
    row: &sqlx::mysql::MySqlRow,
    encryptor: &FernetTokenEncryptor,
) -> Result<ResolvedActiveLlmModel, String> {
    let model_name: String = row.try_get("model_name").map_err(|e| e.to_string())?;
    let encrypted: String = row
        .try_get("api_key_encrypted")
        .map_err(|e| e.to_string())?;
    let base_url: String = row
        .try_get::<Option<String>, _>("base_url")
        .map_err(|e| e.to_string())?
        .unwrap_or_else(|| "https://api.openai.com/v1".to_string());
    let provider: String = row.try_get("provider").map_err(|e| e.to_string())?;
    let api_key = encryptor
        .decrypt(&encrypted)
        .map_err(|e| format!("Decrypt: {e}"))?;

    let quirks_json: String = row
        .try_get("quirks_json")
        .map_err(|e| format!("invalid infra_llm_models.quirks: {e}"))?;
    let quirks: QuirksData = parse_json_column("quirks_json", &quirks_json)?;
    validate_inference_config(&provider, &quirks)?;

    let tags_json: String = row
        .try_get("tags_json")
        .map_err(|e| format!("invalid infra_llm_models.tags: {e}"))?;
    let tags: Vec<String> = parse_json_column("tags_json", &tags_json)?;

    let thinking_protocol = offering_thinking_protocol(
        &quirks,
        &provider,
        &base_url,
        quirks.wire_model_name.as_deref().unwrap_or(&model_name),
    );
    let snapshot: Option<String> = row
        .try_get("thinking_probe_json")
        .map_err(|e| e.to_string())?;
    let identity = probe_identity(
        &provider,
        &base_url,
        quirks.wire_model_name.as_deref().unwrap_or(&model_name),
        &encrypted,
        &quirks_json,
    );
    let thinking_capability = declared_reasoning_capability(&quirks)
        .or_else(|| cached_capability(snapshot.as_deref(), &identity, thinking_protocol));
    let supported_reasoning_efforts = quirks
        .supported_reasoning_efforts
        .clone()
        .or_else(|| cached_efforts(snapshot.as_deref(), &identity, thinking_protocol));
    let response_scope_key = (quirks.inference_protocol
        == Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses))
    .then(|| ResponseScopeKey::for_model(encryptor, &model_name));
    let wire_model_name = quirks.wire_model_name;
    let prompt_cache_capability = quirks.prompt_cache_capability;
    let request_body_overrides = quirks.request_body_overrides;
    let fixed_temperature = quirks.fixed_temperature;
    let request_headers = quirks.request_headers;

    let context_window: i32 = row
        .try_get("context_window")
        .map_err(|e| format!("invalid infra_llm_models.context_window: {e}"))?;
    let context_window = model_context_window_from_db(context_window, &model_name)?;
    let max_completion_tokens: Option<i32> = row
        .try_get("max_completion_tokens")
        .map_err(|e| format!("invalid infra_llm_models.max_completion_tokens: {e}"))?;
    let max_completion_tokens = max_completion_tokens
        .map(|tokens| {
            let tokens = u32::try_from(tokens).map_err(|_| {
                format!(
                    "invalid infra_llm_models.max_completion_tokens for model '{model_name}': {tokens}"
                )
            })?;
            if tokens == 0 {
                return Err(format!(
                    "invalid infra_llm_models.max_completion_tokens for model '{model_name}': must be positive"
                ));
            }
            Ok(tokens)
        })
        .transpose()?;
    if max_completion_tokens.is_some_and(|tokens| tokens >= context_window) {
        return Err(format!(
            "invalid infra_llm_models limits for model '{model_name}': max_completion_tokens must be smaller than context_window"
        ));
    }

    Ok(ResolvedActiveLlmModel {
        inference_protocol: quirks.inference_protocol,
        responses_reasoning_history: quirks.responses_reasoning_history,
        response_scope_key,
        supported_reasoning_efforts,
        price_snapshot: row
            .try_get::<Option<String>, _>("pricing_json")
            .ok()
            .flatten()
            .zip(
                row.try_get::<Option<String>, _>("configuration_updated_at")
                    .ok()
                    .flatten(),
            )
            .and_then(|(raw, revision)| InferencePriceSnapshot::from_configured(&raw, &revision)),
        model_name,
        wire_model_name,
        api_key,
        base_url,
        provider,
        tags,
        request_body_overrides,
        fixed_temperature,
        thinking_protocol: Some(thinking_protocol),
        prompt_cache_capability,
        thinking_capability,
        context_window: Some(context_window),
        max_completion_tokens,
        request_headers,
    })
}

fn normalize_model_selector_for_resolution(requested: &str) -> &str {
    let trimmed = requested.trim();
    if !trimmed.ends_with(')') {
        return trimmed;
    }
    let Some(open) = trimmed.rfind('(') else {
        return trimmed;
    };
    let inner = &trimmed[open + 1..trimmed.len() - 1];
    let base = trimmed[..open].trim_end();
    if inner == "thinking" {
        return base;
    }
    if let Some(effort) = inner.strip_prefix("thinking:") {
        if matches!(
            effort,
            "on" | "off" | "low" | "medium" | "high" | "xhigh" | "max"
        ) {
            return base;
        }
        if let Some(budget) = effort.strip_prefix("budget:")
            && budget.parse::<u32>().is_ok()
        {
            return base;
        }
    }
    trimmed
}

/// Shared columns for all model-resolution queries.
const RESOLVE_COLS: &str = "\
    model_name, api_key_encrypted, base_url, provider, \
    CAST(updated_at AS CHAR) AS configuration_updated_at, \
    CAST(quirks AS CHAR) AS quirks_json, \
    CAST(pricing AS CHAR) AS pricing_json, \
    CAST(tags AS CHAR) AS tags_json, \
    CAST(thinking_probe_json AS CHAR) AS thinking_probe_json, context_window, max_completion_tokens";
const REQUIRED_MODEL_SELECTION_ERROR: &str =
    astra_core::model_override::MISSING_MODEL_SELECTION_MESSAGE;

/// Require an explicitly wired pool reference.
async fn require_pool(
    provided: Option<&sqlx::Pool<sqlx::MySql>>,
    matrixone: &MatrixOneSettings,
) -> Result<sqlx::Pool<sqlx::MySql>, String> {
    match provided {
        Some(p) => Ok(p.clone()),
        None => {
            Err(crate::missing_shared_pool_error("resolve_active_llm_model", matrixone).to_string())
        }
    }
}

/// Resolve the active LLM model from the database for in-process / server-side callers.
///
/// When `preferred` is `Some(name)`, the exact configured row **must** exist and be active —
/// otherwise this returns an error (no aliasing or silent fallback to another model). When
/// `preferred` is `None`, returns an error instead of silently choosing an arbitrary active model.
///
pub async fn resolve_active_llm_model(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    preferred: Option<&str>,
    pool: Option<&sqlx::Pool<sqlx::MySql>>,
) -> Result<ResolvedActiveLlmModel, String> {
    let pref = preferred
        .map(normalize_model_selector_for_resolution)
        .filter(|s| !s.is_empty());
    let Some(name) = pref else {
        tracing::warn!(
            target: "astra_services::models",
            reason = "missing_model_selection",
            "model selection required; refusing implicit first-active model fallback"
        );
        return Err(REQUIRED_MODEL_SELECTION_ERROR.to_string());
    };

    let pool = require_pool(pool, matrixone).await?;
    let cache_key = ActiveLlmModelCacheKey::new(matrixone, name);
    if let Some(cached) = active_llm_model_resolution_cache_lookup(&cache_key) {
        return Ok(cached);
    }

    let _singleflight_guard = ACTIVE_LLM_MODEL_RESOLUTION_LOCKS
        .for_key(&cache_key)
        .lock()
        .await;
    if let Some(cached) = active_llm_model_resolution_cache_lookup(&cache_key) {
        return Ok(cached);
    }

    let resolved = resolve_active_llm_model_uncached(encryptor, name, &pool).await;
    match resolved {
        Ok(resolved) => {
            active_llm_model_resolution_cache_store(cache_key.clone(), resolved.clone());
            Ok(resolved)
        }
        Err(err) => {
            if active_llm_model_resolution_error_allows_stale_cache(&err)
                && let Some(stale) = active_llm_model_resolution_cache_stale_lookup(&cache_key)
            {
                tracing::warn!(
                    target: "astra_services::models",
                    model = %name,
                    error = %err,
                    "active LLM model refresh failed; using stale cached model"
                );
                return Ok(stale);
            }
            Err(err)
        }
    }
}

pub fn validate_model_offering_id(offering_id: &str) -> Result<&str, ModelOfferingResolutionError> {
    if offering_id.is_empty()
        || offering_id.len() > 64
        || offering_id.trim() != offering_id
        || offering_id.chars().any(char::is_control)
    {
        return Err(ModelOfferingResolutionError::InvalidOfferingId);
    }
    Ok(offering_id)
}

const MAX_MODEL_ADMISSION_BATCH: usize = 64;

/// Resolve configured-name selectors against an already authorized catalog.
/// The returned Offering IDs are not execution authority; callers must still
/// use the service admission path before dispatch.
fn resolve_model_selector_offerings(
    selectors: &[ModelSelector],
    catalog: &[ModelListItem],
) -> Result<Vec<String>, (StatusCode, Json<ErrorResponse>)> {
    if selectors.len() > MAX_MODEL_ADMISSION_BATCH {
        return Err(error_response_coded(
            StatusCode::BAD_REQUEST,
            "model selector batch exceeds the supported limit",
            "model_admission_batch_invalid",
        ));
    }
    for selector in selectors {
        selector.validate().map_err(|detail| {
            error_response_coded(StatusCode::BAD_REQUEST, detail, "model_selection_invalid")
        })?;
    }
    crate::delegation_model_requirement::resolve_model_selectors(selectors, catalog)
        .map(|selections| {
            selections
                .into_iter()
                .map(|selection| selection.offering_id)
                .collect()
        })
        .map_err(|detail| {
            error_response_coded(StatusCode::BAD_REQUEST, detail, "model_selection_invalid")
        })
}

fn model_selection_changed_during_admission() -> (StatusCode, Json<ErrorResponse>) {
    error_response_coded(
        StatusCode::CONFLICT,
        "The selected model changed during admission. Refresh model access and retry.",
        "model_selection_changed",
    )
}

/// Keep the catalog identity that resolved a configured name attached through
/// the existing admission read. If the Offering changes between those reads,
/// reject it instead of executing a different model under the same request.
/// This is an in-memory check and adds no database access.
fn validate_model_selector_admissions(
    selectors: &[ModelSelector],
    offering_ids: &[String],
    catalog: Option<&[ModelListItem]>,
    admitted: &[AdmittedModelExecution],
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if selectors.len() != offering_ids.len() || selectors.len() != admitted.len() {
        return Err(error_response_coded(
            StatusCode::BAD_GATEWAY,
            "Model admission returned an incomplete selection batch.",
            "model_admission_incomplete",
        ));
    }

    for ((selector, offering_id), execution) in selectors.iter().zip(offering_ids).zip(admitted) {
        if execution.offering_id != *offering_id {
            return Err(model_selection_changed_during_admission());
        }

        let snapshot_item = if let Some(catalog) = catalog {
            let mut matches = catalog
                .iter()
                .filter(|item| item.offering_id == *offering_id);
            let item = matches.next();
            if matches.next().is_some() {
                return Err(model_selection_changed_during_admission());
            }
            item
        } else {
            None
        };

        let Some(item) = snapshot_item else {
            if matches!(selector, ModelSelector::ConfiguredName { .. }) {
                return Err(model_selection_changed_during_admission());
            }
            continue;
        };

        if let ModelSelector::ConfiguredName { model_name, source } = selector
            && (!item.is_active
                || !astra_core::model_wire::purpose::ModelRequestPurpose::Chat
                    .supported_by(&item.provider)
                || crate::delegation_model_requirement::strict_model_identity_key(&item.name)
                    != crate::delegation_model_requirement::strict_model_identity_key(model_name)
                || source.as_deref().is_some_and(|source| {
                    !item.provider.eq_ignore_ascii_case(source)
                        && !item.access_label.eq_ignore_ascii_case(source)
                }))
        {
            return Err(model_selection_changed_during_admission());
        }

        if item.is_active
            && astra_core::model_wire::purpose::ModelRequestPurpose::Chat
                .supported_by(&item.provider)
            && (execution.model_name != item.name
                || execution.provider != item.provider
                || execution.access_kind != item.access_kind
                || execution.execution_placement != item.execution_placement
                || execution.source_identity.as_ref().is_none_or(|source| {
                    source.provider != item.provider || source.access_label != item.access_label
                }))
        {
            return Err(model_selection_changed_during_admission());
        }
    }
    Ok(())
}

fn validate_model_admission_batch(
    offering_ids: &[String],
) -> Result<(), ModelOfferingResolutionError> {
    if offering_ids.len() > MAX_MODEL_ADMISSION_BATCH {
        return Err(ModelOfferingResolutionError::BatchTooLarge);
    }
    for offering_id in offering_ids {
        validate_model_offering_id(offering_id)?;
    }
    Ok(())
}

/// Resolve a client-visible effective Offering by durable ID.
///
/// This path performs one exact `model_id` lookup and never invokes model-name
/// matching or first-active fallback. Until Offering definitions receive their
/// own table, `infra_llm_models.model_id` is the canonical Phase 0 Offering ID.
pub async fn resolve_active_llm_offering(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    offering_id: &str,
    pool: Option<&sqlx::Pool<sqlx::MySql>>,
) -> Result<ResolvedModelOffering, ModelOfferingResolutionError> {
    let offering_id = validate_model_offering_id(offering_id)?;
    let pool = require_pool(pool, matrixone)
        .await
        .map_err(ModelOfferingResolutionError::Backend)?;
    let cache_key = ActiveLlmModelCacheKey::for_offering_id(matrixone, offering_id);

    if let Some(model) = active_llm_model_resolution_cache_lookup(&cache_key) {
        return Ok(ResolvedModelOffering {
            offering_id: offering_id.to_string(),
            model,
        });
    }

    let _singleflight_guard = ACTIVE_LLM_MODEL_RESOLUTION_LOCKS
        .for_key(&cache_key)
        .lock()
        .await;
    if let Some(model) = active_llm_model_resolution_cache_lookup(&cache_key) {
        return Ok(ResolvedModelOffering {
            offering_id: offering_id.to_string(),
            model,
        });
    }

    let resolved = resolve_active_llm_offering_uncached(encryptor, offering_id, &pool).await;
    match resolved {
        Ok(model) => {
            active_llm_model_resolution_cache_store(cache_key.clone(), model.clone());
            Ok(ResolvedModelOffering {
                offering_id: offering_id.to_string(),
                model,
            })
        }
        Err(error) => {
            if error.allows_stale_cache()
                && let Some(model) = active_llm_model_resolution_cache_stale_lookup(&cache_key)
            {
                tracing::warn!(
                    target: "astra_services::models",
                    offering_id,
                    error = %error,
                    "Offering refresh failed; using stale cached model"
                );
                return Ok(ResolvedModelOffering {
                    offering_id: offering_id.to_string(),
                    model,
                });
            }
            Err(error)
        }
    }
}

/// Revalidate an Offering immediately before provider I/O.
///
/// Unlike catalog browsing and initial selection, this execution boundary
/// never accepts a process-local cache hit or stale fallback. One exact DB
/// read makes revocation and route/credential rotation visible across Server
/// processes on the next provider request. The fresh result replaces the
/// catalog cache; a failed revalidation evicts the corresponding entry.
pub async fn revalidate_active_llm_offering(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    offering_id: &str,
    pool: Option<&sqlx::Pool<sqlx::MySql>>,
) -> Result<ResolvedModelOffering, ModelOfferingResolutionError> {
    let offering_id = validate_model_offering_id(offering_id)?;
    let pool = require_pool(pool, matrixone)
        .await
        .map_err(ModelOfferingResolutionError::Backend)?;
    let cache_key = ActiveLlmModelCacheKey::for_offering_id(matrixone, offering_id);
    match resolve_active_llm_offering_uncached(encryptor, offering_id, &pool).await {
        Ok(model) => {
            active_llm_model_resolution_cache_store(cache_key, model.clone());
            Ok(ResolvedModelOffering {
                offering_id: offering_id.to_string(),
                model,
            })
        }
        Err(error) => {
            active_llm_model_resolution_cache_remove(&cache_key);
            Err(error)
        }
    }
}

/// Revalidate execution material for an authenticated user's effective
/// catalog. Personal Cloud BYOK Offerings are owner-scoped; deployment
/// Offerings retain the existing global catalog behavior.
pub async fn revalidate_admitted_model_execution(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    user_id: &str,
    offering_id: &str,
    pool: Option<&sqlx::Pool<sqlx::MySql>>,
) -> Result<AdmittedModelExecution, ModelOfferingResolutionError> {
    let executions = revalidate_admitted_model_executions(
        matrixone,
        encryptor,
        user_id,
        &[offering_id.to_owned()],
        pool,
    )
    .await?;
    Ok(executions.into_iter().next().expect("singleton admission"))
}

/// Resolve a fixed request-local set with one owner lookup and, if needed,
/// one deployment lookup. No result escapes when any member is invalid.
/// Every call reads current rows; this is not an authorization cache.
pub async fn revalidate_admitted_model_executions(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    user_id: &str,
    offering_ids: &[String],
    provided_pool: Option<&sqlx::MySqlPool>,
) -> Result<Vec<AdmittedModelExecution>, ModelOfferingResolutionError> {
    revalidate_admitted_model_executions_with_access(
        matrixone,
        encryptor,
        user_id,
        offering_ids,
        provided_pool,
        None,
        None,
    )
    .await
}

/// Same batch revalidation when the caller already performed the request's
/// deployment-access check while loading the authorized catalog. Reusing that
/// fact avoids a second identity/policy query; the exact model rows are still
/// read here immediately before provider execution.
async fn revalidate_admitted_model_executions_with_access(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    user_id: &str,
    offering_ids: &[String],
    provided_pool: Option<&sqlx::MySqlPool>,
    deployment_access: Option<bool>,
    subscriptions: Option<&Arc<crate::chatgpt::ChatgptConnections>>,
) -> Result<Vec<AdmittedModelExecution>, ModelOfferingResolutionError> {
    validate_model_admission_batch(offering_ids)?;
    if offering_ids.is_empty() {
        return Ok(Vec::new());
    }
    let pool = require_pool(provided_pool, matrixone)
        .await
        .map_err(ModelOfferingResolutionError::Backend)?;
    let mut seen = BTreeSet::new();
    let unique: Vec<&str> = offering_ids
        .iter()
        .map(String::as_str)
        .filter(|offering_id| seen.insert(*offering_id))
        .collect();

    // Resolve the exact requested IDs and their deployment eligibility in one
    // database snapshot. The personal row retains precedence, including an
    // inactive personal row; neither discovery nor a cached catalog grants
    // access to a deployment credential.
    let shared_enabled = match deployment_access {
        Some(allowed) => allowed,
        None => deployment_mode_allows_shared_models(
            configured_deployment_mode()
                .map_err(ModelOfferingResolutionError::Backend)?
                .as_deref(),
        )
        .map_err(ModelOfferingResolutionError::Backend)?,
    };
    let mut query = QueryBuilder::<sqlx::MySql>::new(
        "SELECT model_id, model_alias, model_name, provider, inference_protocol, responses_reasoning_history, api_key_encrypted, base_url, connection_id,
                context_window, is_active, CAST(thinking_probe_json AS CHAR) AS thinking_probe_json,
                NULL AS configuration_updated_at, NULL AS quirks_json, NULL AS pricing_json,
                NULL AS tags_json, CAST(NULL AS INT) AS max_completion_tokens, 1 AS personal
         FROM user_llm_models WHERE user_id = ",
    );
    query.push_bind(user_id).push(" AND model_id IN (");
    {
        let mut ids = query.separated(", ");
        for id in &unique {
            ids.push_bind(*id);
        }
    }
    query.push(") UNION ALL
         SELECT model_id, model_name AS model_alias, model_name, provider, CAST(NULL AS CHAR(32)) AS inference_protocol, CAST(NULL AS CHAR(16)) AS responses_reasoning_history, api_key_encrypted, base_url, CAST(NULL AS CHAR(64)) AS connection_id,
                context_window, is_active, CAST(thinking_probe_json AS CHAR) AS thinking_probe_json,
                CAST(updated_at AS CHAR) AS configuration_updated_at,
                CAST(quirks AS CHAR) AS quirks_json, CAST(pricing AS CHAR) AS pricing_json,
                CAST(tags AS CHAR) AS tags_json, max_completion_tokens, 0 AS personal
         FROM infra_llm_models WHERE model_id IN (");
    {
        let mut ids = query.separated(", ");
        for id in &unique {
            ids.push_bind(*id);
        }
    }
    query.push(") AND ").push_bind(shared_enabled);
    if deployment_access.is_none() {
        query
            .push(
                " AND NOT EXISTS (SELECT 1 FROM auth_external_identities
                       WHERE astra_user_id = ",
            )
            .push_bind(user_id)
            .push(" AND (provider_id LIKE 'memoria:%' OR provider_id LIKE 'uc:%'))");
    }
    let mut personal = HashMap::new();
    let mut deployment = HashMap::new();
    for row in query
        .build()
        .fetch_all(&pool)
        .await
        .map_err(|error| deployment_batch_query_error(matrixone, &unique, error))?
    {
        let id: String = row.try_get("model_id").map_err(|error| {
            ModelOfferingResolutionError::Backend(format!("invalid Offering model_id: {error}"))
        })?;
        let is_personal: i64 = row.try_get("personal").map_err(|error| {
            ModelOfferingResolutionError::Backend(format!("invalid Offering source: {error}"))
        })?;
        if is_personal != 0 {
            personal.insert(id, row);
        } else {
            deployment.insert(id, row);
        }
    }

    let mut resolved: HashMap<&str, AdmittedModelExecution> = HashMap::new();
    let mut staged = Vec::with_capacity(offering_ids.len());
    for offering_id in offering_ids {
        if let Some(execution) = resolved.get(offering_id.as_str()) {
            staged.push(Ok(execution.clone()));
            continue;
        }
        let result = (|| {
            let execution = if let Some(row) = personal.get(offering_id) {
                admitted_user_model_from_row(row, user_id, offering_id, encryptor)?
            } else {
                let cache_key = ActiveLlmModelCacheKey::for_offering_id(matrixone, offering_id);
                let row = deployment.get(offering_id).ok_or_else(|| {
                    active_llm_model_resolution_cache_remove(&cache_key);
                    ModelOfferingResolutionError::NotFound {
                        offering_id: offering_id.clone(),
                    }
                })?;
                let model = resolved_active_llm_from_offering_row(row, offering_id, encryptor)
                    .inspect_err(|_| {
                        active_llm_model_resolution_cache_remove(&cache_key);
                    })?;
                let execution = AdmittedModelExecution::from_offering(ResolvedModelOffering {
                    offering_id: offering_id.clone(),
                    model: model.clone(),
                })
                .map_err(|error| {
                    active_llm_model_resolution_cache_remove(&cache_key);
                    ModelOfferingResolutionError::Backend(error)
                })?;
                active_llm_model_resolution_cache_store(cache_key, model);
                execution
            };
            Ok(execution)
        })();
        if let Ok(execution) = &result {
            resolved.insert(offering_id.as_str(), execution.clone());
        }
        let failed = result.is_err();
        staged.push(result);
        if failed {
            break;
        }
    }
    let connection_ids: Vec<_> = staged
        .iter()
        .filter_map(|result| result.as_ref().ok())
        .filter_map(|execution| personal.get(&execution.offering_id))
        .filter_map(|row| {
            row.try_get::<Option<String>, _>("connection_id")
                .ok()
                .flatten()
        })
        .collect();
    let bindings = match subscriptions.filter(|_| !connection_ids.is_empty()) {
        Some(service) => Some(service.bindings(user_id, &connection_ids).await),
        None => None,
    };
    let mut ordered = Vec::with_capacity(offering_ids.len());
    for result in staged {
        let mut execution = result?;
        if let Some(connection_id) = personal.get(&execution.offering_id).and_then(|row| {
            row.try_get::<Option<String>, _>("connection_id")
                .ok()
                .flatten()
        }) {
            execution.subscription = Some(
                bindings
                    .as_ref()
                    .and_then(|result| result.as_ref().ok())
                    .and_then(|bindings| bindings.get(&connection_id))
                    .and_then(|result| result.as_ref().ok())
                    .cloned()
                    .ok_or_else(|| ModelOfferingResolutionError::CredentialUnavailable {
                        offering_id: execution.offering_id.clone(),
                    })?,
            );
            if let Some(source) = execution.source_identity.as_mut() {
                source.access_label = format!(
                    "ChatGPT subscription · {}",
                    execution.subscription.as_ref().unwrap().label()
                );
            }
        }
        ordered.push(execution);
    }
    let compatible_endpoints = ordered
        .iter()
        .filter(|execution| {
            execution.access_kind == ModelAccessKind::CloudByok
                && execution.provider == crate::byok_endpoint::COMPATIBLE_PROVIDER
        })
        .map(|execution| execution.base_url.as_str())
        .collect::<Vec<_>>();
    crate::byok_endpoint::require_endpoint_policies(&pool, &compatible_endpoints)
        .await
        .map_err(ModelOfferingResolutionError::Backend)?;
    Ok(ordered)
}

// Native OpenAI BYOK always uses this endpoint. Compatible gateways may have
// different cache and message-boundary semantics and need their own capability.
const OPENAI_BYOK_BASE_URL: &str = "https://api.openai.com/v1";

fn personal_model_cache_capability(
    provider: &str,
    base_url: &str,
    inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
) -> Option<PromptCacheCapabilityData> {
    (provider == "openai"
        && base_url == OPENAI_BYOK_BASE_URL
        && inference_protocol == Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses))
    .then_some(PromptCacheCapabilityData {
        protocol: PromptCacheProtocolData::OpenAiAutoPrefix,
        volatile_placement: PromptCacheVolatilePlacementData::AppendOnlyUserTail,
        volatile_delivery: PromptCacheVolatileDeliveryData::All,
        reuse_scope: None,
    })
}

fn admitted_user_model_from_row(
    row: &sqlx::mysql::MySqlRow,
    user_id: &str,
    offering_id: &str,
    encryptor: &FernetTokenEncryptor,
) -> Result<AdmittedModelExecution, ModelOfferingResolutionError> {
    let alias: String = row.try_get("model_alias").map_err(|error| {
        ModelOfferingResolutionError::Backend(format!(
            "invalid user_llm_models.model_alias: {error}"
        ))
    })?;
    let is_active: i16 = row.try_get("is_active").map_err(|error| {
        ModelOfferingResolutionError::Backend(format!("invalid user_llm_models.is_active: {error}"))
    })?;
    if is_active == 0 {
        return Err(ModelOfferingResolutionError::Inactive {
            offering_id: offering_id.to_string(),
            model_name: alias,
        });
    }
    let encrypted: Option<String> = row.try_get("api_key_encrypted").map_err(|error| {
        ModelOfferingResolutionError::Backend(format!(
            "invalid user_llm_models.api_key_encrypted: {error}"
        ))
    })?;
    let connection: Option<String> = row
        .try_get("connection_id")
        .map_err(|error| ModelOfferingResolutionError::Backend(error.to_string()))?;
    let provider: String = row
        .try_get("provider")
        .map_err(|error| ModelOfferingResolutionError::Backend(error.to_string()))?;
    if encrypted.is_some() == connection.is_some()
        || (provider == crate::chatgpt::PROVIDER) != connection.is_some()
    {
        return Err(ModelOfferingResolutionError::CredentialUnavailable {
            offering_id: offering_id.into(),
        });
    }
    let api_key = encrypted
        .as_deref()
        .map(|value| encryptor.decrypt(value))
        .transpose()
        .map_err(ModelOfferingResolutionError::Backend)?
        .unwrap_or_default();
    let context_window: i32 = row.try_get("context_window").map_err(|error| {
        ModelOfferingResolutionError::Backend(format!(
            "invalid user_llm_models.context_window: {error}"
        ))
    })?;
    let context_window = u32::try_from(context_window).map_err(|_| {
        ModelOfferingResolutionError::Backend(
            "invalid user_llm_models.context_window: must be positive".to_string(),
        )
    })?;
    let base_url: String = row
        .try_get("base_url")
        .map_err(|error| ModelOfferingResolutionError::Backend(error.to_string()))?;
    let upstream: String = row
        .try_get("model_name")
        .map_err(|error| ModelOfferingResolutionError::Backend(error.to_string()))?;
    let inference_protocol =
        user_model_inference_protocol(row).map_err(ModelOfferingResolutionError::Backend)?;
    let responses_reasoning_history =
        user_model_reasoning_history(row).map_err(ModelOfferingResolutionError::Backend)?;
    validate_inference_config(
        &provider,
        &QuirksData {
            inference_protocol,
            responses_reasoning_history,
            ..Default::default()
        },
    )
    .map_err(ModelOfferingResolutionError::Backend)?;
    let protocol = model_thinking_protocol(inference_protocol, &provider, &base_url, &upstream);
    let snapshot: Option<String> = row
        .try_get("thinking_probe_json")
        .map_err(|error| ModelOfferingResolutionError::Backend(error.to_string()))?;
    let identity = probe_identity(
        &provider,
        &base_url,
        &upstream,
        encrypted.as_deref().unwrap_or(""),
        connection.as_deref().unwrap_or(""),
    );
    let thinking_protocol = Some(protocol);
    let thinking_capability = cached_capability(snapshot.as_deref(), &identity, protocol);
    let supported_efforts = connection
        .as_ref()
        .and_then(|_| cached_efforts(snapshot.as_deref(), &identity, protocol));
    let cache_capability =
        personal_model_cache_capability(&provider, &base_url, inference_protocol);
    let mut execution = AdmittedModelExecution {
        supports_image_input: false,
        usage_attestation: None,
        device_binding: None,
        responses_reasoning_history,
        inference_protocol,
        response_scope: None,
        subscription: None,
        admitted_at: std::time::Instant::now(),
        price_snapshot: None,
        offering_id: offering_id.to_string(),
        source_identity: Some(ResolvedModelSourceIdentity {
            provider: provider.clone(),
            access_label: ModelAccessKind::CloudByok.source_label().to_string(),
        }),
        access_kind: ModelAccessKind::CloudByok,
        execution_placement: ModelExecutionPlacement::Server,
        model_name: alias,
        wire_model_name: Some(upstream),
        api_key,
        base_url,
        provider,
        cache_capability,
        thinking_capability,
        fixed_temperature: None,
        supported_reasoning_efforts: supported_efforts,
        thinking_protocol,
        request_body_overrides: None,
        context_window: Some(context_window),
        max_completion_tokens: None,
        header_overrides: HashMap::new(),
        completions_url_override: None,
        request_timeout_ms: None,
    };
    if connection.is_none()
        && inference_protocol == Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses)
    {
        let owner =
            serde_json::to_string(&(user_id, offering_id)).expect("model identity serializes");
        let key = ResponseScopeKey::for_model(encryptor, &owner);
        execution.response_scope =
            Some(response_scope(&execution, &key).map_err(ModelOfferingResolutionError::Backend)?);
    }
    Ok(execution)
}

/// Shared eligibility gate for catalog and execution, including resumed runs.
/// Memoria identities are personal BYOK even on a self-hosted deployment.
async fn deployment_models_allowed(pool: &sqlx::MySqlPool, user_id: &str) -> Result<bool, String> {
    let mode = configured_deployment_mode()?;
    if !deployment_mode_allows_shared_models(mode.as_deref())? {
        return Ok(false);
    }
    let mapped: Option<String> = sqlx::query_scalar(
        "SELECT external_subject FROM auth_external_identities
         WHERE astra_user_id = ? AND (provider_id LIKE 'memoria:%' OR provider_id LIKE 'uc:%')
         LIMIT 1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| format!("Model ownership lookup failed: {error}"))?;
    Ok(mapped.is_none())
}

fn configured_deployment_mode() -> Result<Option<String>, String> {
    std::env::var("ASTRA_DEPLOYMENT_MODE")
        .map(Some)
        .or_else(|error| match error {
            std::env::VarError::NotPresent => Ok(None),
            _ => Err("Invalid ASTRA_DEPLOYMENT_MODE".to_string()),
        })
}

fn deployment_mode_allows_shared_models(mode: Option<&str>) -> Result<bool, String> {
    match mode {
        None | Some("self-hosted") => Ok(true),
        Some("cloud-byok") => Ok(false),
        _ => Err("Invalid ASTRA_DEPLOYMENT_MODE; expected cloud-byok or self-hosted".into()),
    }
}

async fn resolve_active_llm_offering_uncached(
    encryptor: &FernetTokenEncryptor,
    offering_id: &str,
    pool: &sqlx::Pool<sqlx::MySql>,
) -> Result<ResolvedActiveLlmModel, ModelOfferingResolutionError> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RESOLVE_COLS}, is_active FROM infra_llm_models WHERE model_id = ? LIMIT 1"
    )))
    .bind(offering_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| ModelOfferingResolutionError::Backend(format!("DB query: {error}")))?
    .ok_or_else(|| ModelOfferingResolutionError::NotFound {
        offering_id: offering_id.to_string(),
    })?;

    resolved_active_llm_from_offering_row(&row, offering_id, encryptor)
}

fn resolved_active_llm_from_offering_row(
    row: &sqlx::mysql::MySqlRow,
    offering_id: &str,
    encryptor: &FernetTokenEncryptor,
) -> Result<ResolvedActiveLlmModel, ModelOfferingResolutionError> {
    let is_active: i16 = row.try_get("is_active").map_err(|error| {
        ModelOfferingResolutionError::Backend(format!(
            "invalid infra_llm_models.is_active: {error}"
        ))
    })?;
    if is_active == 0 {
        let model_name: String = row.try_get("model_name").map_err(|error| {
            ModelOfferingResolutionError::Backend(format!(
                "invalid infra_llm_models.model_name: {error}"
            ))
        })?;
        return Err(ModelOfferingResolutionError::Inactive {
            offering_id: offering_id.to_string(),
            model_name,
        });
    }

    build_resolved_active_llm_from_row(row, encryptor)
        .map_err(ModelOfferingResolutionError::Backend)
}

async fn resolve_active_llm_model_uncached(
    encryptor: &FernetTokenEncryptor,
    name: &str,
    pool: &sqlx::Pool<sqlx::MySql>,
) -> Result<ResolvedActiveLlmModel, String> {
    // Model identity is a configured name, not free-form text. Resolve it
    // once and fail closed; candidate-aware selection belongs upstream.
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RESOLVE_COLS}, is_active FROM infra_llm_models WHERE model_name = ? LIMIT 1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(|e| format!("DB query: {e}"))?
    .ok_or_else(|| {
        format!(
            "Model '{name}' is not configured on this server; \
             choose an exact configured model name."
        )
    })?;

    let is_active_int: i16 = row
        .try_get("is_active")
        .map_err(|e| format!("invalid infra_llm_models.is_active: {e}"))?;
    if is_active_int == 0 {
        return Err(format!(
            "Model '{name}' is inactive (connectivity failed or disabled). \
             Run `astra admin model check {name}` or pick an active model; \
             the server will not substitute another model."
        ));
    }

    build_resolved_active_llm_from_row(&row, encryptor)
}

/// Resolve the governed Offering used for reasoning / judge / summary tasks.
///
/// Resolution order:
/// 1. If `admin_config.reasoning_offering_id` is set, resolve that exact
///    Offering (strict — errors if it is invalid, missing, or inactive).
/// 2. Otherwise, pick the cheapest active model by `pricing.completion` (falls back to
///    lexicographic `model_name` ordering among rows with equal or missing pricing).
/// 3. Otherwise, returns `Err`.
pub async fn resolve_reasoning_offering(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    admin_config: &dyn crate::admin_config::AdminConfigService,
    pool: Option<&sqlx::Pool<sqlx::MySql>>,
) -> Result<ResolvedModelOffering, String> {
    // 1. Admin override
    if let Some(offering_id) = admin_config
        .get(crate::admin_config::ADMIN_CONFIG_KEY_REASONING_OFFERING)
        .await?
    {
        let offering = resolve_active_llm_offering(matrixone, encryptor, &offering_id, pool)
            .await
            .map_err(|error| error.to_string())?;
        if !astra_core::model_wire::purpose::ModelRequestPurpose::Chat
            .supported_by(&offering.model.provider)
        {
            return Err("Selected Offering does not support reasoning/chat requests".into());
        }
        return Ok(offering);
    }

    // 2. Cheapest active. MatrixOne JSON function support is uneven, so sort in Rust:
    //    pull all active rows and pick the minimum completion price.
    let pool = require_pool(pool, matrixone).await?;

    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT model_id, {RESOLVE_COLS} FROM infra_llm_models WHERE is_active = 1 AND provider != 'typesafe'"
    )))
    .fetch_all(&pool)
    .await
    .map_err(|e| format!("DB query reasoning: {e}"))?;

    if rows.is_empty() {
        return Err(
            "No active LLM model configured. Run `astra admin model add` then \
             `astra admin model check`, or set `reasoning_offering_id` to an active Offering."
                .to_string(),
        );
    }

    let entries: Vec<(String, String)> = rows
        .iter()
        .map(|row| {
            let name: String = row
                .try_get("model_name")
                .map_err(|e| format!("invalid infra_llm_models.model_name: {e}"))?;
            let pricing_json: String = row
                .try_get("pricing_json")
                .map_err(|e| format!("invalid infra_llm_models.pricing: {e}"))?;
            Ok((name, pricing_json))
        })
        .collect::<Result<_, String>>()?;
    // Pick the row with the lowest completion price. See [`rank_cheapest_index`].
    let best_idx = rank_cheapest_index(&entries);
    let offering_id: String = rows[best_idx]
        .try_get("model_id")
        .map_err(|error| format!("invalid infra_llm_models.model_id: {error}"))?;
    Ok(ResolvedModelOffering {
        offering_id,
        model: build_resolved_active_llm_from_row(&rows[best_idx], encryptor)?,
    })
}

fn row_has_selector_tag(row: &sqlx::mysql::MySqlRow) -> Result<bool, String> {
    let tags_json: String = row
        .try_get("tags_json")
        .map_err(|e| format!("invalid infra_llm_models.tags: {e}"))?;
    let tags: Vec<String> = parse_json_column("tags_json", &tags_json)?;
    Ok(tags.iter().any(|tag| tag == "selector"))
}

fn row_thinking_capability(
    row: &sqlx::mysql::MySqlRow,
) -> Result<Option<ThinkingCapability>, String> {
    let name: String = row.try_get("model_name").map_err(|e| e.to_string())?;
    let provider: String = row.try_get("provider").map_err(|e| e.to_string())?;
    let base_url: Option<String> = row.try_get("base_url").map_err(|e| e.to_string())?;
    let base_url = base_url.as_deref().unwrap_or("https://api.openai.com/v1");
    let encrypted: String = row
        .try_get("api_key_encrypted")
        .map_err(|e| e.to_string())?;
    let config: String = row.try_get("quirks_json").map_err(|e| e.to_string())?;
    let quirks: QuirksData = parse_json_column("quirks_json", &config)?;
    validate_inference_config(&provider, &quirks)?;
    let upstream = quirks.wire_model_name.as_deref().unwrap_or(&name);
    let protocol = offering_thinking_protocol(&quirks, &provider, base_url, upstream);
    let identity = probe_identity(&provider, base_url, upstream, &encrypted, &config);
    let raw: Option<String> = row
        .try_get("thinking_probe_json")
        .map_err(|e| e.to_string())?;
    Ok(declared_reasoning_capability(&quirks)
        .or_else(|| cached_capability(raw.as_deref(), &identity, protocol)))
}

/// Priority tiers for model sorting in the memory-selector chain.
///
/// Lower value = higher preference. Sorted by:
/// 1. `selector`-tagged models (`has_selector_tag = true`) always preferred over
///    general models.
/// 2. Within each tier, models compatible with `thinking=off` are preferred over
///    models that only support thinking modes.
/// 3. Models without a current bound observation sit in the middle — preferred
///    over known thinking-only, but behind observed off-compatible models.
fn memory_model_priority(
    has_selector_tag: bool,
    thinking_capability: Option<ThinkingCapability>,
) -> u8 {
    // Both and None are observed off-compatible capabilities.
    let off_compatible = matches!(
        thinking_capability,
        Some(ThinkingCapability::Both | ThinkingCapability::None)
    );
    let incompatible = matches!(
        thinking_capability,
        Some(ThinkingCapability::EffortOnly | ThinkingCapability::NativeOnly)
    );
    // (has_selector_tag, off_compatible, incompatible):
    //   false,false means unknown/unprobed capability (including None option).
    match (has_selector_tag, off_compatible, incompatible) {
        (true, true, _) => 0,       // selector + known off-compatible
        (true, false, false) => 1,  // selector + unknown capability
        (false, true, _) => 2,      // general + known off-compatible
        (false, false, false) => 3, // general + unknown capability
        (true, false, true) => 4,   // selector + thinking-only (worst within selector)
        (false, false, true) => 5,  // general + thinking-only (worst overall)
    }
}

fn rank_memory_model_candidate_indices(
    rows: &[sqlx::mysql::MySqlRow],
) -> Result<Vec<usize>, String> {
    let mut keys: Vec<(usize, u8, f64, String)> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let priority =
                memory_model_priority(row_has_selector_tag(row)?, row_thinking_capability(row)?);
            let pricing_json: String = row
                .try_get("pricing_json")
                .map_err(|e| format!("invalid infra_llm_models.pricing: {e}"))?;
            let name: String = row
                .try_get("model_name")
                .map_err(|e| format!("invalid infra_llm_models.model_name: {e}"))?;
            Ok((index, priority, score_completion(&pricing_json), name))
        })
        .collect::<Result<_, String>>()?;
    keys.sort_by(|left, right| {
        left.1
            .cmp(&right.1)
            .then_with(|| {
                left.2
                    .partial_cmp(&right.2)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| left.3.cmp(&right.3))
    });
    Ok(keys.into_iter().map(|(index, _, _, _)| index).collect())
}

/// Resolve ordered candidates for memory-related decisions (relevance
/// filtering and L1b extraction).
///
/// Ordering prioritizes:
/// 1. `"selector"`-tagged models that are known to support `thinking=off`
/// 2. unprobed selector-tagged models
/// 3. non-selector models that are known to support `thinking=off`
/// 4. unprobed non-selector models
/// 5. thinking-only models as a last resort
///
/// Within each bucket, cheaper completion pricing wins.
pub async fn resolve_memory_offerings(
    matrixone: &MatrixOneSettings,
    encryptor: &FernetTokenEncryptor,
    user_id: &str,
    pool: Option<&sqlx::Pool<sqlx::MySql>>,
) -> Result<Vec<ResolvedModelOffering>, String> {
    let pool = require_pool(pool, matrixone).await?;

    // A memory-write grant is not authorization to spend deployment credentials.
    // The caller may separately resolve an owner-selected personal Offering.
    if !deployment_models_allowed(&pool, user_id).await? {
        return Ok(Vec::new());
    }

    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT model_id, {RESOLVE_COLS} FROM infra_llm_models WHERE is_active = 1 AND provider != 'typesafe'"
    )))
    .fetch_all(&pool)
    .await
    .map_err(|e| format!("DB query memory model: {e}"))?;

    if rows.is_empty() {
        return Ok(Vec::new());
    }

    rank_memory_model_candidate_indices(&rows)?
        .into_iter()
        .map(|index| {
            let offering_id: String = rows[index]
                .try_get("model_id")
                .map_err(|error| format!("invalid infra_llm_models.model_id: {error}"))?;
            Ok(ResolvedModelOffering {
                offering_id,
                model: build_resolved_active_llm_from_row(&rows[index], encryptor)?,
            })
        })
        .collect()
}

/// Return the index of the cheapest entry by `pricing.completion`.
///
/// * Missing / unproven pricing is treated as `+infinity`,
///   so they lose to any priced row.
/// * Ties on price are broken by ascending `model_name` (so the result is deterministic).
///
/// Panics if `entries` is empty. Callers must ensure at least one entry.
pub(crate) fn rank_cheapest_index(entries: &[(String, String)]) -> usize {
    assert!(
        !entries.is_empty(),
        "rank_cheapest_index called with no entries"
    );
    let mut best_idx = 0;
    let mut best_score = score_completion(&entries[0].1);
    let mut best_name = entries[0].0.as_str();
    for (idx, (name, pricing_json)) in entries.iter().enumerate().skip(1) {
        let score = score_completion(pricing_json);
        let cmp = score
            .partial_cmp(&best_score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| name.as_str().cmp(best_name));
        if cmp == std::cmp::Ordering::Less {
            best_idx = idx;
            best_score = score;
            best_name = name.as_str();
        }
    }
    best_idx
}

fn score_completion(pricing_json: &str) -> f64 {
    configured_pricing_from_stored(pricing_json)
        .map(|p| p.completion)
        .unwrap_or(f64::INFINITY)
}

fn validate_context_window_value(value: i32, field: &str) -> Result<u32, String> {
    if value <= 0 {
        Err(format!(
            "{field} must be a positive token count, got {value}"
        ))
    } else {
        Ok(value as u32)
    }
}

fn require_create_context_window(
    value: Option<i32>,
) -> Result<i32, (StatusCode, Json<ErrorResponse>)> {
    let value = value.ok_or_else(|| {
        error_response(
            StatusCode::BAD_REQUEST,
            "context_window is required for registered models".to_string(),
        )
    })?;
    validate_context_window_value(value, "context_window")
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    Ok(value)
}

fn validate_update_context_window(
    value: Option<i32>,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if let Some(value) = value {
        validate_context_window_value(value, "context_window")
            .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    }
    Ok(())
}

fn model_context_window_from_db(value: i32, model_name: &str) -> Result<u32, String> {
    validate_context_window_value(
        value,
        &format!("infra_llm_models.context_window for model '{model_name}'"),
    )
}

fn validate_model_list_limit(limit: u32) -> u32 {
    limit.clamp(1, crate::pagination::MAX_API_LIST_LIMIT)
}

fn model_list_query_limit(limit: u32) -> i64 {
    i64::from(validate_model_list_limit(limit)) + 1
}

fn validate_model_list_cursor(
    cursor: &ModelListCursor,
) -> Result<ModelListCursor, (StatusCode, Json<ErrorResponse>)> {
    let provider = cursor.provider.trim();
    if provider.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid model list cursor: provider is required",
        ));
    }
    let model_name = cursor.model_name.trim();
    if model_name.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid model list cursor: model_name is required",
        ));
    }
    let model_id = cursor.model_id.trim();
    if model_id.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid model list cursor: model_id is required",
        ));
    }
    Ok(ModelListCursor {
        provider: provider.to_string(),
        model_name: model_name.to_string(),
        model_id: model_id.to_string(),
    })
}

fn model_list_cursor_from_item(
    item: &ModelListItem,
) -> Result<ModelListCursor, (StatusCode, Json<ErrorResponse>)> {
    validate_model_list_cursor(&ModelListCursor {
        provider: item.provider.clone(),
        model_name: item.name.clone(),
        model_id: item.offering_id.clone(),
    })
}

fn model_list_item_after_cursor(item: &ModelListItem, cursor: &ModelListCursor) -> bool {
    (
        item.provider.as_str(),
        item.name.as_str(),
        item.offering_id.as_str(),
    ) > (
        cursor.provider.as_str(),
        cursor.model_name.as_str(),
        cursor.model_id.as_str(),
    )
}

fn sort_model_list_items(items: &mut [ModelListItem]) {
    items.sort_by(|left, right| {
        left.provider
            .cmp(&right.provider)
            .then_with(|| left.name.cmp(&right.name))
            .then_with(|| left.offering_id.cmp(&right.offering_id))
    });
}

fn model_list_page_from_items(
    mut items: Vec<ModelListItem>,
    limit: u32,
    cursor: Option<ModelListCursor>,
) -> Result<ModelListPage, (StatusCode, Json<ErrorResponse>)> {
    let limit = validate_model_list_limit(limit);
    let cursor = cursor
        .as_ref()
        .map(validate_model_list_cursor)
        .transpose()?;
    let total = u32::try_from(items.len())
        .map_err(|error| internal_error(format!("model list total exceeds u32: {error}")))?;
    sort_model_list_items(&mut items);
    if let Some(cursor) = &cursor {
        items.retain(|item| model_list_item_after_cursor(item, cursor));
    }
    let has_more = items.len() > limit as usize;
    if has_more {
        items.truncate(limit as usize);
    }
    let next_cursor = if has_more {
        items.last().map(model_list_cursor_from_item).transpose()?
    } else {
        None
    };
    Ok(ModelListPage {
        items,
        next_cursor,
        limit,
        total,
    })
}

/// User-owned Server-side BYOK model configuration.
///
/// The credential is deliberately absent. It is accepted only on create or
/// rotation and is never projected back through the API.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserModelRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_probe: Option<ThinkingProbeResult>,
    pub model_id: String,
    pub name: String,
    pub provider: String,
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    pub model: String,
    pub base_url: String,
    pub context_window: i32,
    pub is_default: bool,
    pub is_active: bool,
    pub credential_configured: bool,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, PartialEq, Eq)]
pub struct UserModelCreateRequestData {
    pub connection_id: Option<String>,
    pub name: String,
    pub provider: String,
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    pub model: String,
    pub base_url: Option<String>,
    pub api_key: String,
    pub context_window: i32,
    pub is_default: bool,
}

impl std::fmt::Debug for UserModelCreateRequestData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserModelCreateRequestData")
            .field("name", &self.name)
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("api_key", &"<redacted>")
            .field("context_window", &self.context_window)
            .field("is_default", &self.is_default)
            .finish()
    }
}

#[derive(Clone, Default, PartialEq)]
pub struct UserModelUpdateRequestData {
    pub api_key: Option<String>,
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    pub context_window: Option<i32>,
    pub is_default: Option<bool>,
    pub is_active: Option<bool>,
}

impl std::fmt::Debug for UserModelUpdateRequestData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserModelUpdateRequestData")
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("context_window", &self.context_window)
            .field("is_default", &self.is_default)
            .field("is_active", &self.is_active)
            .finish()
    }
}

// ── Trait ─────────────────────────────────────────────────────────────────────

/// Request-scoped, credential-free catalog and its default policy. This is
/// never a cached admission grant; execution still revalidates its Offering.
#[derive(Clone)]
pub struct UserModelCatalog {
    pub items: Vec<ModelListItem>,
    pub default_offering_id: Option<String>,
    pub allows_deployment: bool,
    pub device_inventory_unavailable: bool,
}

async fn read_user_model_catalog<T: ModelService + ?Sized>(
    service: &T,
    user_id: String,
) -> Result<UserModelCatalog, (StatusCode, Json<ErrorResponse>)> {
    Ok(UserModelCatalog {
        items: service.list_models(user_id.clone(), false).await?,
        default_offering_id: service
            .default_user_model_offering_id(user_id.clone())
            .await?,
        allows_deployment: service.allows_deployment_models(user_id).await?,
        device_inventory_unavailable: false,
    })
}

#[async_trait]
pub trait ModelService: Send + Sync {
    async fn model_connection_operation(
        &self,
        _user_id: String,
        _operation: crate::chatgpt::ConnectionOperation,
    ) -> Result<Value, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response_coded(
            StatusCode::SERVICE_UNAVAILABLE,
            "chatgpt_subscription_unavailable",
            "Model connections are not configured",
        ))
    }
    async fn user_model_catalog(
        &self,
        user_id: String,
    ) -> Result<UserModelCatalog, (StatusCode, Json<ErrorResponse>)> {
        read_user_model_catalog(self, user_id).await
    }

    /// Resolve only the effective Chat default. Implementations may use a
    /// targeted query instead of materializing the complete catalog; the
    /// returned Offering is still revalidated by `admit_model_offering`
    /// immediately before provider I/O.
    async fn default_chat_model_offering_id(
        &self,
        user_id: String,
    ) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
        let catalog = self.user_model_catalog(user_id).await?;
        let offerings = model_catalog_for_purpose(
            catalog.items,
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        );
        let declared = server_model_access_declarations_for_models(
            catalog.allows_deployment,
            catalog.device_inventory_unavailable,
            &offerings,
        );
        let user_default = catalog
            .default_offering_id
            .map(|offering_id| ModelDefaultCandidate {
                offering_id,
                source: ModelDefaultSource::Astra,
                scope: ModelDefaultScope::EffectiveCatalog,
            });
        let offering_views = offerings
            .into_iter()
            .map(ModelListItemResponse::from)
            .collect::<Vec<_>>();
        project_model_access_with_default(
            declared,
            offering_views,
            user_default,
            chrono::Utc::now().to_rfc3339(),
        )
        .map(|projection| projection.default_offering_id)
        .map_err(|error| {
            tracing::error!(error = %error, "Server Model Access default resolution is invalid");
            error_response_coded(
                StatusCode::SERVICE_UNAVAILABLE,
                "Server default model policy is unavailable",
                "model_default_unavailable",
            )
        })
    }
    /// Credential-free preflight. This is not authorization for later requests.
    async fn validate_user_model_endpoint(
        &self,
        _user_id: String,
        _base_url: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("user model service not configured"))
    }

    async fn create_user_model(
        &self,
        _user_id: String,
        _request: UserModelCreateRequestData,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("user model service not configured"))
    }

    async fn list_user_models(
        &self,
        _user_id: String,
    ) -> Result<Vec<UserModelRecord>, (StatusCode, Json<ErrorResponse>)> {
        Ok(Vec::new())
    }

    async fn get_user_model(
        &self,
        _user_id: String,
        _model_id: String,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("user model service not configured"))
    }

    async fn update_user_model(
        &self,
        _user_id: String,
        _model_id: String,
        _request: UserModelUpdateRequestData,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("user model service not configured"))
    }

    async fn delete_user_model(
        &self,
        _user_id: String,
        _model_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("user model service not configured"))
    }

    async fn check_user_model(
        &self,
        _user_id: String,
        _model_id: String,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("user model service not configured"))
    }

    async fn default_user_model_offering_id(
        &self,
        _user_id: String,
    ) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
        Ok(None)
    }

    /// Revalidate and materialize an Offering for one authenticated user.
    async fn allows_deployment_models(
        &self,
        _user_id: String,
    ) -> Result<bool, (StatusCode, Json<ErrorResponse>)> {
        Ok(true)
    }

    /// Revalidate and materialize an Offering for one authenticated user.
    /// The default implementation preserves the deployment catalog behavior;
    /// database-backed services additionally resolve user-owned BYOK rows.
    async fn admit_model_offering(
        &self,
        _user_id: String,
        offering_id: String,
    ) -> Result<AdmittedModelExecution, (StatusCode, Json<ErrorResponse>)> {
        let offering = self.revalidate_model_offering(offering_id).await?;
        AdmittedModelExecution::from_offering(offering).map_err(internal_error)
    }

    /// Admit a bounded set of exact Offerings for one authenticated user.
    /// Implementations with storage should batch their reads; the default
    /// keeps custom ModelService implementations compatible with this owner.
    async fn admit_model_offerings(
        &self,
        user_id: String,
        offering_ids: Vec<String>,
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        validate_model_admission_batch(&offering_ids)
            .map_err(model_offering_resolution_error_response)?;
        let mut admitted: HashMap<String, AdmittedModelExecution> = HashMap::new();
        let mut ordered = Vec::with_capacity(offering_ids.len());
        for offering_id in offering_ids {
            if let Some(execution) = admitted.get(&offering_id) {
                ordered.push(execution.clone());
                continue;
            }
            let execution = self
                .admit_model_offering(user_id.clone(), offering_id.clone())
                .await?;
            admitted.insert(offering_id, execution.clone());
            ordered.push(execution);
        }
        Ok(ordered)
    }

    /// Admit selectors against a catalog that was already loaded by the
    /// authenticated request boundary. The catalog is only a pure lookup
    /// input; execution material is still freshly admitted below.
    ///
    /// Keeping this operation on `ModelService` prevents runtime callers from
    /// growing a second selector/admission coordinator. It is also useful for
    /// implementations whose default selector path would otherwise reload the
    /// same catalog.
    async fn admit_model_selectors_from_catalog(
        &self,
        user_id: String,
        selectors: Vec<ModelSelector>,
        catalog: &[ModelListItem],
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        let offering_ids = resolve_model_selector_offerings(&selectors, catalog)?;
        let admitted = self
            .admit_model_offerings(user_id, offering_ids.clone())
            .await?;
        validate_model_selector_admissions(&selectors, &offering_ids, Some(catalog), &admitted)?;
        Ok(admitted)
    }

    /// Resolve and admit a bounded child selection batch. Exact Offering IDs
    /// retain the existing admission-only path. Configured names trigger one
    /// authorized catalog read for the whole batch, followed by the same
    /// all-or-error Offering admission; no per-slot lookup is permitted.
    async fn admit_model_selectors(
        &self,
        user_id: String,
        selectors: Vec<ModelSelector>,
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        if selectors.len() > MAX_MODEL_ADMISSION_BATCH {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "model selector batch exceeds the supported limit",
                "model_admission_batch_invalid",
            ));
        }
        for selector in &selectors {
            selector.validate().map_err(|detail| {
                error_response_coded(StatusCode::BAD_REQUEST, detail, "model_selection_invalid")
            })?;
        }
        if selectors.is_empty() {
            return Ok(Vec::new());
        }
        let offering_ids = if selectors
            .iter()
            .any(|selector| matches!(selector, ModelSelector::ConfiguredName { .. }))
        {
            let catalog = self.list_models(user_id.clone(), false).await?;
            return self
                .admit_model_selectors_from_catalog(user_id, selectors, &catalog)
                .await;
        } else {
            selectors
                .iter()
                .map(|selector| match selector {
                    ModelSelector::OfferingId { offering_id } => Ok(offering_id.clone()),
                    ModelSelector::ConfiguredName { .. } => Err(error_response_coded(
                        StatusCode::BAD_REQUEST,
                        "configured model name requires catalog resolution",
                        "model_selection_invalid",
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let admitted = self
            .admit_model_offerings(user_id, offering_ids.clone())
            .await?;
        validate_model_selector_admissions(&selectors, &offering_ids, None, &admitted)?;
        Ok(admitted)
    }

    async fn create_model(
        &self,
        user_id: String,
        request: ModelCreateRequestData,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn list_models(
        &self,
        user_id: String,
        is_admin: bool,
    ) -> Result<Vec<ModelListItem>, (StatusCode, Json<ErrorResponse>)>;

    /// List models using a stable seek cursor ordered by provider, model name,
    /// and durable model id. Implementations without a native seek query may
    /// materialize the complete authoritative catalog and page it in memory.
    async fn list_models_page(
        &self,
        user_id: String,
        is_admin: bool,
        limit: u32,
        cursor: Option<ModelListCursor>,
    ) -> Result<ModelListPage, (StatusCode, Json<ErrorResponse>)> {
        let limit = validate_model_list_limit(limit);
        let items = self.list_models(user_id, is_admin).await?;
        model_list_page_from_items(items, limit, cursor)
    }

    /// Return a revision for the complete effective catalog, independent of
    /// the page currently being transferred.
    async fn model_catalog_revision(
        &self,
        user_id: String,
        is_admin: bool,
    ) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
        let items = self.list_models(user_id, is_admin).await?;
        Ok(model_catalog_revision(&items))
    }

    async fn get_model(
        &self,
        model_name: String,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)>;

    /// Resolve one exact active Offering into short-lived execution material.
    /// Implementations must not fall back to model names or alternate rows.
    async fn resolve_model_offering(
        &self,
        offering_id: String,
    ) -> Result<ResolvedModelOffering, (StatusCode, Json<ErrorResponse>)>;

    /// Resolve execution material without accepting a catalog cache hit.
    /// Provider request boundaries call this method so revocation, credential
    /// rotation, and route rotation become visible before network I/O.
    async fn revalidate_model_offering(
        &self,
        offering_id: String,
    ) -> Result<ResolvedModelOffering, (StatusCode, Json<ErrorResponse>)> {
        self.resolve_model_offering(offering_id).await
    }

    async fn update_model(
        &self,
        model_name: String,
        request: ModelUpdateRequestData,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn delete_model(
        &self,
        model_name: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)>;

    async fn check_model(
        &self,
        model_name: String,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)>;
}

// ── Database implementation ──────────────────────────────────────────────────

#[derive(Clone)]
pub struct DatabaseModelService {
    matrixone: MatrixOneSettings,
    pool: Option<SharedPool>,
    encryptor: std::sync::Arc<FernetTokenEncryptor>,
    catalog_revision_cache: Arc<Mutex<HashMap<bool, CachedCatalogRevision>>>,
    uc_provider: Option<crate::auth::uc::UcNativeProvider>,
    subscriptions: Arc<crate::chatgpt::ChatgptConnections>,
    #[cfg(any(test, feature = "e2e-hooks", feature = "external-contract-tests"))]
    deepseek_test_endpoint: Option<std::net::SocketAddr>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CachedCatalogRevision {
    fingerprint: CatalogRevisionFingerprint,
    revision: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CatalogRevisionFingerprint {
    total: i64,
    min_updated_at: Option<String>,
    max_updated_at: Option<String>,
}

#[derive(Debug)]
struct ChatDefaultCandidateRow {
    is_active: bool,
    connection_id: Option<String>,
    offering_id: String,
    model_name: String,
    provider: String,
    is_default: bool,
    is_user_model: bool,
    updated_at: String,
}

/// Parse a required JSON column without degrading malformed persisted data to defaults.
fn parse_json_column<T>(column: &'static str, raw: &str) -> Result<T, String>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_str::<T>(raw)
        .map_err(|error| format!("invalid infra_llm_models.{column}: {error}"))
}

impl DatabaseModelService {
    /// Confine synthetic DeepSeek providers to one test service and loopback.
    #[cfg(any(test, feature = "e2e-hooks", feature = "external-contract-tests"))]
    pub fn with_deepseek_test_endpoint(
        mut self,
        endpoint: std::net::SocketAddr,
    ) -> Result<Self, &'static str> {
        if !endpoint.ip().is_loopback() || endpoint.port() == 0 {
            return Err("test endpoint must be a nonzero loopback address");
        }
        self.deepseek_test_endpoint = Some(endpoint);
        Ok(self)
    }

    #[cfg(any(test, feature = "e2e-hooks"))]
    pub fn with_chatgpt_config(mut self, config: crate::chatgpt::ChatgptConfig) -> Self {
        self.subscriptions = Arc::new(crate::chatgpt::ChatgptConnections::new(
            self.pool.clone(),
            self.encryptor.clone(),
            Ok(config),
        ));
        self
    }

    /// Test-only access to this service's own subscription connections: each
    /// `with_chatgpt_config` stack owns a separate in-memory token cache, so
    /// integration tests simulating cross-instance expiry must clear every
    /// instance's cache, not just one.
    #[cfg(any(test, feature = "e2e-hooks"))]
    pub fn subscription_connections_for_test(&self) -> &Arc<crate::chatgpt::ChatgptConnections> {
        &self.subscriptions
    }

    fn subscription_thinking_snapshot(
        binding: &crate::chatgpt::ExecutionCredential,
        model: &str,
        efforts: Vec<String>,
    ) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
        let protocol = ThinkingProtocol::ResponsesReasoning;
        let identity = probe_identity(
            crate::chatgpt::PROVIDER,
            binding.api_base()?,
            model,
            "",
            binding.connection_id(),
        );
        ThinkingProbeSnapshot::declared(identity, protocol, efforts)
            .map(|snapshot| serde_json::to_string(&snapshot))
            .transpose()
            .map_err(internal_error)
    }

    async fn create_subscription_model(
        &self,
        user_id: String,
        request: UserModelCreateRequestData,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        let (connection_id, name, model, binding, thinking_snapshot, pool) = async {
        if request.provider != crate::chatgpt::PROVIDER
            || !request.api_key.is_empty()
            || request.base_url.is_some()
            || request.responses_reasoning_history.is_some()
            || request.inference_protocol.is_some_and(|protocol| {
                protocol != astra_core::model_wire::LlmProviderProtocol::OpenAiResponses
            })
        {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "Subscription models require a ChatGPT connection and no API key or custom endpoint",
                "model_credentials_invalid",
            ));
        }
        let connection_id = request.connection_id.as_deref().ok_or_else(|| {
            error_response_coded(
                StatusCode::BAD_REQUEST,
                "Select a ChatGPT connection",
                "model_connection_required",
            )
        })?;
        let name = validate_user_model_identifier("name", &request.name)?;
        let model = validate_user_model_identifier("model", &request.model)?;
        validate_context_window_value(request.context_window, "context_window")
            .map_err(|e| error_response(StatusCode::BAD_REQUEST, e))?;
        let (binding, efforts) = self
            .subscriptions
            .probe(&user_id, connection_id, &model)
            .await?;
        let thinking_snapshot = Self::subscription_thinking_snapshot(&binding, &model, efforts)?;
        let pool = self.get_pool().await.map_err(internal_error)?;
        let duplicate: i64 =
            query_scalar("SELECT COUNT(*) FROM user_llm_models WHERE user_id=? AND model_alias=?")
                .bind(&user_id)
                .bind(&name)
                .fetch_one(&pool)
                .await
                .map_err(internal_error)?;
        if duplicate != 0 {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Model alias already exists",
            ));
        }
        Ok::<_, (StatusCode, Json<ErrorResponse>)>((connection_id, name, model, binding, thinking_snapshot, pool))
        }.await.map_err(model_not_saved)?;
        let model_id = Uuid::new_v4().to_string();
        let mut tx = pool.begin().await.map_err(internal_error)?;
        binding.lock_current(&mut tx).await?;
        if request.is_default {
            query("UPDATE user_llm_models SET is_default=0,updated_at=NOW(6) WHERE user_id=?")
                .bind(&user_id)
                .execute(&mut *tx)
                .await
                .map_err(internal_error)?;
        }
        query(astra_core::matrixone_statement_with_null_shape("INSERT INTO user_llm_models (model_id,user_id,model_alias,model_name,provider,api_key_encrypted,connection_id,base_url,context_window,is_default,is_active,thinking_probe_json) VALUES (?,?,?,?,?,NULL,?,?,?,?,1,?)", [thinking_snapshot.is_some()]))
            .bind(&model_id).bind(&user_id).bind(name).bind(model).bind(crate::chatgpt::PROVIDER).bind(connection_id)
            .bind(self.subscriptions.api_base()?).bind(request.context_window).bind(if request.is_default {1_i16} else {0_i16}).bind(thinking_snapshot)
            .execute(&mut *tx).await.map_err(internal_error)?;
        tx.commit().await.map_err(internal_error)?;
        self.get_user_model(user_id, model_id).await
    }
    pub fn new(
        matrixone: MatrixOneSettings,
        encryptor: std::sync::Arc<FernetTokenEncryptor>,
    ) -> Self {
        Self {
            matrixone,
            subscriptions: Arc::new(crate::chatgpt::ChatgptConnections::new(
                None,
                encryptor.clone(),
                crate::chatgpt::ChatgptConfig::from_env(),
            )),
            encryptor,
            pool: None,
            catalog_revision_cache: Arc::new(Mutex::new(HashMap::new())),
            uc_provider: None,
            #[cfg(any(test, feature = "e2e-hooks", feature = "external-contract-tests"))]
            deepseek_test_endpoint: None,
        }
    }

    fn model_record_from_row(
        row: sqlx::mysql::MySqlRow,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        let is_active_int: i16 = row.try_get("is_active").map_err(internal_error)?;
        let input_mod_json: String = row
            .try_get("input_modalities_json")
            .map_err(internal_error)?;
        let output_mod_json: String = row
            .try_get("output_modalities_json")
            .map_err(internal_error)?;
        let supported_json: String = row
            .try_get("supported_parameters_json")
            .map_err(internal_error)?;
        let pricing_json: String = row.try_get("pricing_json").map_err(internal_error)?;
        let tags_json: String = row.try_get("tags_json").map_err(internal_error)?;
        let quirks_json: String = row.try_get("quirks_json").map_err(internal_error)?;

        let model_name: String = row.try_get("model_name").map_err(internal_error)?;
        let provider: String = row.try_get("provider").map_err(internal_error)?;
        let base_url: Option<String> = row.try_get("base_url").map_err(internal_error)?;
        let encrypted: Option<String> = row.try_get("api_key_encrypted").map_err(internal_error)?;
        let quirks: QuirksData =
            parse_json_column("quirks_json", &quirks_json).map_err(internal_error)?;
        validate_inference_config(&provider, &quirks).map_err(internal_error)?;
        let upstream = quirks.wire_model_name.as_deref().unwrap_or(&model_name);
        let base = base_url.as_deref().unwrap_or("https://api.openai.com/v1");
        let protocol = offering_thinking_protocol(&quirks, &provider, base, upstream);
        let raw: Option<String> = row.try_get("thinking_probe_json").map_err(internal_error)?;
        let (thinking_capability, thinking_probe) = match (encrypted.as_deref(), raw.as_deref()) {
            (Some(encrypted), Some(raw)) => {
                let identity = probe_identity(&provider, base, upstream, encrypted, &quirks_json);
                serde_json::from_str::<ThinkingProbeSnapshot>(raw)
                    .ok()
                    .map(|snapshot| {
                        (
                            snapshot.capability(&identity, protocol),
                            snapshot.result(&identity, protocol),
                        )
                    })
                    .unwrap_or_default()
            }
            _ => (None, None),
        };
        let thinking_capability = declared_reasoning_capability(&quirks).or(thinking_capability);
        let context_window: i32 = row.try_get("context_window").map_err(internal_error)?;
        let context_window = model_context_window_from_db(context_window, &model_name)
            .map_err(internal_error)? as i32;

        Ok(ModelRecord {
            model_id: row.try_get("model_id").map_err(internal_error)?,
            name: model_name,
            provider,
            base_url,
            description: row.try_get("description").map_err(internal_error)?,
            is_active: is_active_int != 0,
            context_window,
            max_completion_tokens: row
                .try_get("max_completion_tokens")
                .map_err(internal_error)?,
            input_modalities: parse_json_column("input_modalities_json", &input_mod_json)
                .map_err(internal_error)?,
            output_modalities: parse_json_column("output_modalities_json", &output_mod_json)
                .map_err(internal_error)?,
            supported_parameters: parse_json_column("supported_parameters_json", &supported_json)
                .map_err(internal_error)?,
            pricing: parse_json_column("pricing_json", &pricing_json).map_err(internal_error)?,
            architecture: row.try_get("architecture").map_err(internal_error)?,
            tags: parse_json_column("tags_json", &tags_json).map_err(internal_error)?,
            quirks,
            connectivity: None,
            thinking_capability,
            thinking_probe,
        })
    }
    pub fn with_pool(mut self, pool: SharedPool) -> Self {
        self.subscriptions = Arc::new(crate::chatgpt::ChatgptConnections::new(
            Some(pool.clone()),
            self.encryptor.clone(),
            crate::chatgpt::ChatgptConfig::from_env(),
        ));
        self.pool = Some(pool);
        self
    }

    fn invalidate_catalog_revision_cache(&self) {
        self.catalog_revision_cache
            .lock()
            .expect("catalog revision cache lock poisoned")
            .clear();
    }

    async fn get_pool(&self) -> Result<sqlx::Pool<sqlx::MySql>, sqlx::Error> {
        crate::require_shared_pool(self.pool.as_ref(), "DatabaseModelService", &self.matrixone)
    }

    fn model_list_item_from_row(
        row: &sqlx::mysql::MySqlRow,
    ) -> Result<ModelListItem, (StatusCode, Json<ErrorResponse>)> {
        let is_active_int: i16 = row.try_get("is_active").map_err(internal_error)?;
        let name: String = row.try_get("model_name").map_err(internal_error)?;
        let context_window: i32 = row.try_get("context_window").map_err(internal_error)?;
        let context_window =
            model_context_window_from_db(context_window, &name).map_err(internal_error)? as i32;
        let pricing_json: String = row.try_get("pricing_json").map_err(internal_error)?;
        let configuration_updated_at: String = row
            .try_get("configuration_updated_at")
            .map_err(internal_error)?;

        let provider: String = row.try_get("provider").map_err(internal_error)?;
        let base_url: Option<String> = row.try_get("base_url").map_err(internal_error)?;
        let quirks_json: String = row.try_get("quirks_json").map_err(internal_error)?;
        let quirks: QuirksData =
            parse_json_column("quirks_json", &quirks_json).map_err(internal_error)?;
        validate_inference_config(&provider, &quirks).map_err(internal_error)?;
        let protocol = offering_thinking_protocol(
            &quirks,
            &provider,
            base_url.as_deref().unwrap_or("https://api.openai.com/v1"),
            quirks.wire_model_name.as_deref().unwrap_or(&name),
        );

        let snapshot: Option<String> =
            row.try_get("thinking_probe_json").map_err(internal_error)?;
        let encrypted: Option<String> = row.try_get("api_key_encrypted").map_err(internal_error)?;
        let identity = encrypted.as_deref().map(|encrypted| {
            probe_identity(
                &provider,
                base_url.as_deref().unwrap_or("https://api.openai.com/v1"),
                quirks.wire_model_name.as_deref().unwrap_or(&name),
                encrypted,
                &quirks_json,
            )
        });
        let thinking_capability = declared_reasoning_capability(&quirks).or_else(|| {
            identity
                .as_deref()
                .and_then(|identity| cached_capability(snapshot.as_deref(), identity, protocol))
        });
        let supported_reasoning_efforts =
            quirks.supported_reasoning_efforts.clone().or_else(|| {
                identity
                    .as_deref()
                    .and_then(|identity| cached_efforts(snapshot.as_deref(), identity, protocol))
            });

        Ok(ModelListItem {
            supports_image_input: false,
            supported_reasoning_efforts,
            thinking_protocol: Some(protocol),
            offering_id: row.try_get("model_id").map_err(internal_error)?,
            access_id: "self-hosted".to_string(),
            access_kind: ModelAccessKind::SelfHosted,
            access_label: "Self-hosted".to_string(),
            execution_placement: ModelExecutionPlacement::Server,
            name,
            provider,
            description: row.try_get("description").map_err(internal_error)?,
            is_active: is_active_int != 0,
            context_window,
            max_completion_tokens: row
                .try_get("max_completion_tokens")
                .map_err(internal_error)?,
            architecture: row.try_get("architecture").map_err(internal_error)?,
            thinking_capability,
            pricing: catalog_pricing_from_stored(&pricing_json, &configuration_updated_at),
        })
    }

    fn user_model_record_from_row(
        row: &sqlx::mysql::MySqlRow,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        let context_window: i32 = row.try_get("context_window").map_err(internal_error)?;
        validate_context_window_value(context_window, "user model context_window")
            .map_err(internal_error)?;
        let is_default: i16 = row.try_get("is_default").map_err(internal_error)?;
        let is_active: i16 = row.try_get("is_active").map_err(internal_error)?;
        let provider: String = row.try_get("provider").map_err(internal_error)?;
        let base: String = row.try_get("base_url").map_err(internal_error)?;
        let model: String = row.try_get("model_name").map_err(internal_error)?;
        let encrypted: Option<String> = row.try_get("api_key_encrypted").map_err(internal_error)?;
        let raw: Option<String> = row.try_get("thinking_probe_json").map_err(internal_error)?;
        let connection: Option<String> = row.try_get("connection_id").map_err(internal_error)?;
        let inference_protocol = user_model_inference_protocol(row).map_err(internal_error)?;
        let responses_reasoning_history =
            user_model_reasoning_history(row).map_err(internal_error)?;
        let thinking_probe = raw
            .as_deref()
            .and_then(|value| serde_json::from_str::<ThinkingProbeSnapshot>(value).ok())
            .and_then(|snapshot| {
                snapshot.result(
                    &probe_identity(
                        &provider,
                        &base,
                        &model,
                        encrypted.as_deref().unwrap_or(""),
                        connection.as_deref().unwrap_or(""),
                    ),
                    model_thinking_protocol(inference_protocol, &provider, &base, &model),
                )
            });
        Ok(UserModelRecord {
            thinking_probe,
            model_id: row.try_get("model_id").map_err(internal_error)?,
            name: row.try_get("model_alias").map_err(internal_error)?,
            provider,
            inference_protocol,
            responses_reasoning_history,
            model,
            base_url: base,
            context_window,
            is_default: is_default != 0,
            is_active: is_active != 0,
            credential_configured: true,
            created_at: row.try_get("created_at_text").map_err(internal_error)?,
            updated_at: row.try_get("updated_at_text").map_err(internal_error)?,
        })
    }

    async fn user_model_row(
        &self,
        user_id: &str,
        model_id: &str,
    ) -> Result<Option<sqlx::mysql::MySqlRow>, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        query(sqlx::AssertSqlSafe(format!(
            "SELECT {USER_MODEL_SELECT_COLS} FROM user_llm_models WHERE user_id = ? AND model_id = ?"
        )))
        .bind(user_id)
        .bind(model_id)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)
    }

    /// Materialize the effective server catalog after the caller has already
    /// established deployment eligibility for this request. The eligibility
    /// result is intentionally passed in, rather than cached: identity
    /// revocation must remain visible at every admission boundary while a
    /// single catalog read must not repeat the same authorization lookup.
    async fn list_models_with_deployment_access(
        &self,
        user_id: String,
        is_admin: bool,
        deployment_allowed: bool,
    ) -> Result<Vec<ModelListItem>, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;

        let sql = if is_admin {
            format!(
                "SELECT {} FROM infra_llm_models ORDER BY provider, model_name, model_id",
                MODEL_LIST_SELECT_COLS
            )
        } else {
            format!(
                "SELECT {} FROM infra_llm_models WHERE is_active = 1 ORDER BY provider, model_name, model_id",
                MODEL_LIST_SELECT_COLS
            )
        };
        let rows = if is_admin || deployment_allowed {
            query(sqlx::AssertSqlSafe(sql))
                .fetch_all(&pool)
                .await
                .map_err(internal_error)?
        } else {
            Vec::new()
        };

        let mut models = Vec::with_capacity(rows.len());
        for row in rows {
            models.push(Self::model_list_item_from_row(&row)?);
        }
        if !is_admin && !user_id.is_empty() {
            let user_rows = query(sqlx::AssertSqlSafe(format!(
                "SELECT {USER_MODEL_SELECT_COLS} \
                 FROM user_llm_models WHERE user_id = ? AND is_active = 1 \
                 ORDER BY provider, model_alias, model_id",
            )))
            .bind(&user_id)
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;
            let labels = if user_rows.iter().any(|row| {
                row.try_get::<Option<String>, _>("connection_id")
                    .ok()
                    .flatten()
                    .is_some()
            }) {
                self.subscriptions.catalog_labels(&user_id).await?
            } else {
                HashMap::new()
            };
            for row in user_rows {
                let connection_id = row
                    .try_get::<Option<String>, _>("connection_id")
                    .map_err(internal_error)?;
                if connection_id
                    .as_ref()
                    .is_some_and(|id| !labels.contains_key(id))
                {
                    continue;
                }
                let record = Self::user_model_record_from_row(&row)?;
                let protocol = model_thinking_protocol(
                    record.inference_protocol,
                    &record.provider,
                    &record.base_url,
                    &record.model,
                );
                let thinking_capability = record
                    .thinking_probe
                    .filter(|result| {
                        result.error.is_none() || result.capability != ThinkingCapability::None
                    })
                    .map(|result| result.capability);
                let raw: Option<String> =
                    row.try_get("thinking_probe_json").map_err(internal_error)?;
                let encrypted: Option<String> =
                    row.try_get("api_key_encrypted").map_err(internal_error)?;
                let identity = probe_identity(
                    &record.provider,
                    &record.base_url,
                    &record.model,
                    encrypted.as_deref().unwrap_or(""),
                    connection_id.as_deref().unwrap_or(""),
                );
                let efforts = connection_id
                    .as_ref()
                    .and_then(|_| cached_efforts(raw.as_deref(), &identity, protocol));
                models.push(ModelListItem {
                    supports_image_input: false,
                    supported_reasoning_efforts: efforts,
                    thinking_protocol: Some(protocol),
                    offering_id: record.model_id,
                    access_id: connection_id
                        .as_ref()
                        .map(|id| format!("chatgpt:{id}"))
                        .unwrap_or_else(|| "cloud-byok".into()),
                    access_kind: ModelAccessKind::CloudByok,
                    access_label: if let Some(id) = &connection_id {
                        format!("ChatGPT subscription · {}", labels[id])
                    } else {
                        "Cloud BYOK".into()
                    },
                    execution_placement: ModelExecutionPlacement::Server,
                    name: record.name,
                    provider: record.provider,
                    description: Some("Personal BYOK model".to_string()),
                    is_active: record.is_active,
                    context_window: record.context_window,
                    max_completion_tokens: None,
                    architecture: None,
                    thinking_capability,
                    pricing: None,
                });
            }
        }
        sort_model_list_items(&mut models);
        Ok(models)
    }

    async fn default_user_model_offering_id_from_rows(
        &self,
        user_id: String,
    ) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        query_scalar(
            "SELECT model_id FROM user_llm_models \
             WHERE user_id = ? AND is_default = 1 AND (is_active = 1 OR connection_id IS NOT NULL) \
             ORDER BY updated_at DESC, model_id ASC LIMIT 1",
        )
        .bind(user_id)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)
    }

    async fn uc_user_model_catalog(
        &self,
        user_id: &str,
        subject: &str,
    ) -> Result<UserModelCatalog, (StatusCode, Json<ErrorResponse>)> {
        let mut catalog = self.genesis_catalog(subject).await?;
        let device = self.device_catalog(user_id, subject).await;
        let device_inventory_unavailable = device.is_none();
        catalog.items.extend(device.into_iter().flatten());
        Ok(UserModelCatalog {
            items: catalog.items,
            default_offering_id: catalog.default_offering_id,
            allows_deployment: false,
            device_inventory_unavailable,
        })
    }

    async fn admit_uc_offerings(
        &self,
        user_id: &str,
        subject: &str,
        offering_ids: &[String],
        catalog: Option<&genesis::GenesisCatalog>,
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        let mut admitted = Vec::with_capacity(offering_ids.len());
        let mut fetched = None;
        for id in offering_ids {
            let execution = if id.starts_with("runner-") {
                self.admit_device(user_id, id).await?
            } else {
                let authorized = match catalog.or(fetched.as_ref()) {
                    Some(existing) => existing,
                    None => fetched.insert(self.genesis_catalog(subject).await?),
                };
                self.admit_genesis_from_catalog(authorized, id)?
            };
            admitted.push(execution);
        }
        Ok(admitted)
    }

    async fn admit_row_model_offerings(
        &self,
        user_id: &str,
        offering_ids: &[String],
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        revalidate_admitted_model_executions_with_access(
            &self.matrixone,
            self.encryptor.as_ref(),
            user_id,
            offering_ids,
            self.pool.as_ref().map(SharedPool::get),
            None,
            Some(&self.subscriptions),
        )
        .await
        .map_err(model_offering_resolution_error_response)
    }

    async fn admit_row_model_offerings_with_access(
        &self,
        user_id: &str,
        offering_ids: &[String],
        deployment_allowed: bool,
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        revalidate_admitted_model_executions_with_access(
            &self.matrixone,
            self.encryptor.as_ref(),
            user_id,
            offering_ids,
            self.pool.as_ref().map(SharedPool::get),
            Some(deployment_allowed),
            Some(&self.subscriptions),
        )
        .await
        .map_err(model_offering_resolution_error_response)
    }
}

pub const MODEL_SELECT_COLS: &str = "\
    model_id, model_name, provider, base_url, description, is_active, \
    context_window, max_completion_tokens, architecture, \
    CAST(input_modalities AS CHAR) AS input_modalities_json, \
    CAST(output_modalities AS CHAR) AS output_modalities_json, \
    CAST(supported_parameters AS CHAR) AS supported_parameters_json, \
    CAST(pricing AS CHAR) AS pricing_json, \
    CAST(tags AS CHAR) AS tags_json, \
    CAST(quirks AS CHAR) AS quirks_json, \
    api_key_encrypted, CAST(thinking_probe_json AS CHAR) AS thinking_probe_json";
const MODEL_LIST_SELECT_COLS: &str = "\
    model_id, model_name, provider, base_url, CAST(quirks AS CHAR) AS quirks_json, description, is_active, \
    api_key_encrypted, CAST(thinking_probe_json AS CHAR) AS thinking_probe_json, \
    context_window, max_completion_tokens, architecture, \
    CAST(pricing AS CHAR) AS pricing_json, \
    CAST(updated_at AS CHAR) AS configuration_updated_at";
const MODEL_LIST_CURSOR_SQL: &str = " AND (provider > ? \
     OR (provider = ? AND model_name > ?) \
     OR (provider = ? AND model_name = ? AND model_id > ?))";
const MODEL_LIST_ORDER_SQL: &str = " ORDER BY provider ASC, model_name ASC, model_id ASC LIMIT ?";
const USER_MODEL_SELECT_COLS: &str = "model_id, model_alias, model_name, provider, inference_protocol, responses_reasoning_history, base_url, \
    api_key_encrypted, connection_id, CAST(thinking_probe_json AS CHAR) AS thinking_probe_json, \
    context_window, is_default, is_active, \
    CAST(created_at AS CHAR) AS created_at_text, CAST(updated_at AS CHAR) AS updated_at_text";

async fn ensure_probed_admin_model_is_current(
    pool: &sqlx::MySqlPool,
    row: &sqlx::mysql::MySqlRow,
    model_name: &str,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let model_id: String = row.try_get("model_id").map_err(internal_error)?;
    let provider: String = row.try_get("provider").map_err(internal_error)?;
    let base_url: Option<String> = row.try_get("base_url").map_err(internal_error)?;
    let encrypted: Option<String> = row.try_get("api_key_encrypted").map_err(internal_error)?;
    let quirks: String = row.try_get("quirks_json").map_err(internal_error)?;
    let updated_at: String = row
        .try_get("configuration_updated_at")
        .map_err(internal_error)?;
    let current = query(astra_core::matrixone_statement_with_null_shape(
        "SELECT 1 FROM infra_llm_models WHERE model_id = ? AND model_name = ? \
         AND provider = ? AND base_url <=> ? AND api_key_encrypted <=> ? \
         AND CAST(quirks AS CHAR) = ? AND CAST(updated_at AS CHAR) = ?",
        [base_url.is_some(), encrypted.is_some()],
    ))
    .bind(model_id)
    .bind(model_name)
    .bind(provider)
    .bind(base_url)
    .bind(encrypted)
    .bind(quirks)
    .bind(updated_at)
    .fetch_optional(pool)
    .await
    .map_err(internal_error)?;
    if current.is_none() {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Model changed during connectivity check; check again",
        ));
    }
    Ok(())
}

async fn ensure_probed_user_model_is_current(
    pool: &sqlx::MySqlPool,
    user_id: &str,
    row: &sqlx::mysql::MySqlRow,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let model_id: String = row.try_get("model_id").map_err(internal_error)?;
    let model: String = row.try_get("model_name").map_err(internal_error)?;
    let provider: String = row.try_get("provider").map_err(internal_error)?;
    let base_url: String = row.try_get("base_url").map_err(internal_error)?;
    let key: Option<String> = row.try_get("api_key_encrypted").map_err(internal_error)?;
    let protocol: Option<String> = row.try_get("inference_protocol").map_err(internal_error)?;
    let history: Option<String> = row
        .try_get("responses_reasoning_history")
        .map_err(internal_error)?;
    let connection: Option<String> = row.try_get("connection_id").map_err(internal_error)?;
    let current = query(astra_core::matrixone_statement_with_null_shape(
        "SELECT 1 FROM user_llm_models WHERE user_id = ? AND model_id = ? \
         AND model_name = ? AND provider = ? AND base_url = ? AND api_key_encrypted <=> ? \
         AND inference_protocol <=> ? AND responses_reasoning_history <=> ? AND connection_id <=> ?",
        [key.is_some(), protocol.is_some(), history.is_some(), connection.is_some()],
    ))
    .bind(user_id).bind(model_id).bind(model).bind(provider).bind(base_url)
    .bind(key).bind(protocol).bind(history).bind(connection)
    .fetch_optional(pool).await.map_err(internal_error)?;
    if current.is_none() {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Model changed during connectivity check; check again",
        ));
    }
    Ok(())
}

#[async_trait]
impl ModelService for DatabaseModelService {
    async fn model_connection_operation(
        &self,
        user_id: String,
        operation: crate::chatgpt::ConnectionOperation,
    ) -> Result<Value, (StatusCode, Json<ErrorResponse>)> {
        let available = self.uc_subject(&user_id).await?.is_none();
        if matches!(&operation, crate::chatgpt::ConnectionOperation::List) {
            let mut value = if available {
                self.subscriptions.operate(&user_id, operation).await?
            } else {
                serde_json::json!({"items": []})
            };
            value["management_available"] = serde_json::json!(available);
            value["chatgpt"] = if available {
                self.subscriptions.availability()
            } else {
                serde_json::json!({"available": false})
            };
            return Ok(value);
        }
        if !available {
            return Err(error_response_coded(
                StatusCode::FORBIDDEN,
                "This deployment manages your model access through MOI",
                "personal_model_management_unavailable",
            ));
        }
        self.subscriptions.operate(&user_id, operation).await
    }
    async fn allows_deployment_models(
        &self,
        user_id: String,
    ) -> Result<bool, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        deployment_models_allowed(&pool, &user_id)
            .await
            .map_err(internal_error)
    }

    async fn user_model_catalog(
        &self,
        user_id: String,
    ) -> Result<UserModelCatalog, (StatusCode, Json<ErrorResponse>)> {
        if let Some(subject) = self.uc_subject(&user_id).await? {
            return self.uc_user_model_catalog(&user_id, &subject).await;
        }

        // `list_models` historically performed this lookup internally, and
        // the generic catalog builder then asked for it again. Keep one
        // request-local authorization fact for the two catalog components;
        // execution admission still revalidates independently later.
        let allows_deployment = self.allows_deployment_models(user_id.clone()).await?;
        let items = self
            .list_models_with_deployment_access(user_id.clone(), false, allows_deployment)
            .await?;
        Ok(UserModelCatalog {
            items,
            // UC identity was already checked above. Reuse that branch fact
            // so the non-UC row lookup does not repeat the identity query.
            default_offering_id: self
                .default_user_model_offering_id_from_rows(user_id)
                .await?,
            allows_deployment,
            device_inventory_unavailable: false,
        })
    }

    async fn default_chat_model_offering_id(
        &self,
        user_id: String,
    ) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
        if let Some(subject) = self.uc_subject(&user_id).await? {
            let catalog = self.genesis_catalog(&subject).await?;
            return Ok(catalog
                .default_offering_id
                .or_else(|| {
                    catalog
                        .items
                        .into_iter()
                        .find(|item| {
                            astra_core::model_wire::purpose::ModelRequestPurpose::Chat
                                .supported_by(&item.provider)
                        })
                        .map(|item| item.offering_id)
                })
                .filter(|offering_id| validate_model_offering_id(offering_id).is_ok()));
        }

        let pool = self.get_pool().await.map_err(internal_error)?;
        let deployment_allowed = deployment_models_allowed(&pool, &user_id)
            .await
            .map_err(internal_error)?;
        let candidate_sql = if deployment_allowed {
            "SELECT offering_id, model_name, provider, is_default, is_user_model, updated_at_text, is_active, connection_id
             FROM (
                 SELECT model_id AS offering_id, model_alias AS model_name, provider,
                        is_default, is_active, connection_id, 1 AS is_user_model,
                        CAST(updated_at AS CHAR) AS updated_at_text
                 FROM user_llm_models
                 WHERE user_id = ? AND (is_active = 1 OR (is_default = 1 AND connection_id IS NOT NULL))
                 UNION ALL
                 SELECT model_id AS offering_id, model_name, provider,
                        0 AS is_default, is_active, CAST(NULL AS CHAR(64)) AS connection_id, 0 AS is_user_model,
                        CAST(updated_at AS CHAR) AS updated_at_text
                 FROM infra_llm_models
                 WHERE is_active = 1
             ) AS candidate_offerings"
        } else {
            "SELECT model_id AS offering_id, model_alias AS model_name, provider,
                    is_default, is_active, connection_id, 1 AS is_user_model,
                    CAST(updated_at AS CHAR) AS updated_at_text
             FROM user_llm_models
             WHERE user_id = ? AND (is_active = 1 OR (is_default = 1 AND connection_id IS NOT NULL))"
        };
        let rows = query(candidate_sql)
            .bind(&user_id)
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;
        let candidates = rows
            .into_iter()
            .map(|row| {
                Ok::<_, (StatusCode, Json<ErrorResponse>)>(ChatDefaultCandidateRow {
                    is_active: row.try_get::<i16, _>("is_active").map_err(internal_error)? != 0,
                    connection_id: row.try_get("connection_id").map_err(internal_error)?,
                    offering_id: row.try_get("offering_id").map_err(internal_error)?,
                    model_name: row.try_get("model_name").map_err(internal_error)?,
                    provider: row.try_get("provider").map_err(internal_error)?,
                    is_default: row
                        .try_get::<i64, _>("is_default")
                        .map_err(internal_error)?
                        != 0,
                    is_user_model: row
                        .try_get::<i64, _>("is_user_model")
                        .map_err(internal_error)?
                        != 0,
                    updated_at: row.try_get("updated_at_text").map_err(internal_error)?,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let unavailable = || {
            error_response_coded(
                StatusCode::SERVICE_UNAVAILABLE,
                "Server default model policy is unavailable",
                "model_default_unavailable",
            )
        };
        let chat = astra_core::model_wire::purpose::ModelRequestPurpose::Chat;
        let mut effective_ids = BTreeSet::new();
        let mut effective = Vec::with_capacity(candidates.len());
        let subscription_labels = if candidates
            .iter()
            .any(|candidate| candidate.connection_id.is_some())
        {
            self.subscriptions.catalog_labels(&user_id).await?
        } else {
            HashMap::new()
        };
        for candidate in &candidates {
            if !candidate.is_active {
                continue;
            }
            if candidate
                .connection_id
                .as_ref()
                .is_some_and(|id| !subscription_labels.contains_key(id))
            {
                continue;
            }
            if !chat.supported_by(&candidate.provider) {
                continue;
            }
            if validate_model_offering_id(&candidate.offering_id).is_err() {
                tracing::error!(
                    offering_id = %candidate.offering_id,
                    "effective Chat catalog contains an invalid Offering identity"
                );
                return Err(unavailable());
            }
            if !effective_ids.insert(candidate.offering_id.clone()) {
                tracing::error!(
                    offering_id = %candidate.offering_id,
                    "effective Chat catalog contains a duplicate Offering identity"
                );
                return Err(unavailable());
            }
            effective.push(candidate);
        }

        // The single candidate statement gives default and fallback rows one
        // database snapshot. Preserve the old default query's precedence for
        // malformed data that contains more than one active user default:
        // newest updated_at wins, then the smallest Offering ID.
        if let Some(default) = candidates
            .iter()
            .filter(|candidate| candidate.is_user_model && candidate.is_default)
            .max_by(|left, right| {
                left.updated_at
                    .cmp(&right.updated_at)
                    .then_with(|| right.offering_id.cmp(&left.offering_id))
            })
        {
            if let Some(connection_id) = &default.connection_id {
                if !default.is_active {
                    return Err(error_response_coded(
                        StatusCode::CONFLICT,
                        "Reconnect or inspect the selected subscription model",
                        "model_connection_reauthentication_required",
                    ));
                }
                self.subscriptions.binding(&user_id, connection_id).await?;
            }
            if !chat.supported_by(&default.provider) {
                return Ok(None);
            }
            return Ok(Some(default.offering_id.clone()));
        }

        effective.sort_by(|left, right| {
            left.provider
                .cmp(&right.provider)
                .then_with(|| left.model_name.cmp(&right.model_name))
                .then_with(|| left.offering_id.cmp(&right.offering_id))
        });
        Ok(effective
            .first()
            .map(|candidate| candidate.offering_id.clone()))
    }

    async fn validate_user_model_endpoint(
        &self,
        _user_id: String,
        base_url: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        crate::byok_endpoint::require_endpoint_policy(&pool, &base_url)
            .await
            .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
        // Validate DNS without sending an HTTP request or accepting any secret.
        crate::byok_endpoint::endpoint_client(&base_url)
            .await
            .map_err(|error| {
                let (status, code) = if error.kind == astra_core::ErrorKind::InvalidRequest {
                    (StatusCode::BAD_REQUEST, "model_endpoint_invalid")
                } else {
                    (StatusCode::BAD_GATEWAY, "model_endpoint_network")
                };
                astra_core::error_response_coded(status, error.message, code)
            })?;
        Ok(())
    }

    async fn create_user_model(
        &self,
        user_id: String,
        mut request: UserModelCreateRequestData,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        request.provider = request.provider.trim().to_ascii_lowercase();
        if request.connection_id.is_some() || request.provider == crate::chatgpt::PROVIDER {
            return self.create_subscription_model(user_id, request).await;
        }
        // Only failures before the creation transaction can be retried
        // without an ambiguous commit outcome.
        let (name, model, provider, base_url, encrypted_key, pool) = async {
            let name = validate_user_model_identifier("name", &request.name)?;
            let model = validate_user_model_identifier("model", &request.model)?;
            let provider = request.provider.trim().to_ascii_lowercase();
            validate_inference_config(
                &provider,
                &QuirksData {
                    inference_protocol: request.inference_protocol,
                    responses_reasoning_history: request.responses_reasoning_history,
                    ..Default::default()
                },
            )
            .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
            let base_url = user_byok_base_url(&provider, request.base_url.as_deref())?;
            #[cfg(any(test, feature = "e2e-hooks", feature = "external-contract-tests"))]
            let base_url = match (provider.as_str(), self.deepseek_test_endpoint) {
                ("deepseek", Some(endpoint)) => format!("http://{endpoint}"),
                _ => base_url,
            };
            validate_context_window_value(request.context_window, "context_window")
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
            validate_user_model_api_key(&request.api_key)?;

            let pool = self.get_pool().await.map_err(internal_error)?;
            let duplicate = query(
                "SELECT 1 FROM user_llm_models WHERE user_id = ? AND model_alias = ? LIMIT 1",
            )
            .bind(&user_id)
            .bind(&name)
            .fetch_optional(&pool)
            .await
            .map_err(internal_error)?;
            if duplicate.is_some() {
                return Err(error_response(
                    StatusCode::CONFLICT,
                    format!("User model '{name}' already exists"),
                ));
            }

            if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER {
                crate::byok_endpoint::require_endpoint_policy(&pool, &base_url)
                    .await
                    .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
            }

            let encrypted_key = self
                .encryptor
                .encrypt(&request.api_key)
                .map_err(internal_error)?;
            validate_connectivity_for_protocol(
                &provider,
                &model,
                &request.api_key,
                Some(&base_url),
                None,
                None,
                request.inference_protocol,
            )
            .await
            .map_err(|error| error.response(&provider, Some(&base_url)))?;

            Ok::<_, (StatusCode, Json<ErrorResponse>)>((
                name,
                model,
                provider,
                base_url,
                encrypted_key,
                pool,
            ))
        }
        .await
        .map_err(model_not_saved)?;

        let model_id = Uuid::new_v4().to_string();
        let mut tx = pool.begin().await.map_err(internal_error)?;
        if request.is_default {
            query(
                "UPDATE user_llm_models SET is_default = 0, updated_at = NOW(6) WHERE user_id = ?",
            )
            .bind(&user_id)
            .execute(&mut *tx)
            .await
            .map_err(internal_error)?;
        }
        query(astra_core::matrixone_statement_with_null_shape(
            "INSERT INTO user_llm_models \
             (model_id, user_id, model_alias, model_name, provider, inference_protocol, responses_reasoning_history, api_key_encrypted, base_url, \
              context_window, is_default, is_active, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(6), NOW(6))",
             [request.inference_protocol.is_some(), request.responses_reasoning_history.is_some()],
        ))
        .bind(&model_id)
        .bind(&user_id)
        .bind(&name)
        .bind(&model)
        .bind(&provider)
        .bind(request.inference_protocol.map(|protocol| protocol.as_str()))
        .bind(request.responses_reasoning_history.map(|history| history.as_str()))
        .bind(&encrypted_key)
        .bind(&base_url)
        .bind(request.context_window)
        .bind(if request.is_default { 1_i16 } else { 0_i16 })
        .execute(&mut *tx)
        .await
        .map_err(internal_error)?;
        tx.commit().await.map_err(internal_error)?;

        self.get_user_model(user_id, model_id).await
    }

    async fn list_user_models(
        &self,
        user_id: String,
    ) -> Result<Vec<UserModelRecord>, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let rows = query(sqlx::AssertSqlSafe(format!(
            "SELECT {USER_MODEL_SELECT_COLS} FROM user_llm_models \
             WHERE user_id = ? ORDER BY is_default DESC, model_alias ASC, model_id ASC"
        )))
        .bind(user_id)
        .fetch_all(&pool)
        .await
        .map_err(internal_error)?;
        rows.iter().map(Self::user_model_record_from_row).collect()
    }

    async fn get_user_model(
        &self,
        user_id: String,
        model_id: String,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        let row = self
            .user_model_row(&user_id, &model_id)
            .await?
            .ok_or_else(user_model_not_found)?;
        Self::user_model_record_from_row(&row)
    }

    async fn update_user_model(
        &self,
        user_id: String,
        model_id: String,
        request: UserModelUpdateRequestData,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        if request.api_key.is_none()
            && request.inference_protocol.is_none()
            && request.responses_reasoning_history.is_none()
            && request.context_window.is_none()
            && request.is_default.is_none()
            && request.is_active.is_none()
        {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "At least one user model field must be supplied",
            ));
        }
        if let Some(context_window) = request.context_window {
            validate_context_window_value(context_window, "context_window")
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
        }
        if request.is_default == Some(true) && request.is_active == Some(false) {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "A disabled user model cannot be the default",
            ));
        }

        let existing = self
            .user_model_row(&user_id, &model_id)
            .await?
            .ok_or_else(user_model_not_found)?;
        let provider: String = existing.try_get("provider").map_err(internal_error)?;
        let model: String = existing.try_get("model_name").map_err(internal_error)?;
        let base_url: String = existing.try_get("base_url").map_err(internal_error)?;
        let previous_protocol = user_model_inference_protocol(&existing).map_err(internal_error)?;
        let previous_history = user_model_reasoning_history(&existing).map_err(internal_error)?;
        let inference_protocol = request.inference_protocol.or(previous_protocol);
        let responses_reasoning_history = if inference_protocol
            == Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses)
        {
            request.responses_reasoning_history.or(previous_history)
        } else {
            request.responses_reasoning_history
        };
        validate_inference_config(
            &provider,
            &QuirksData {
                inference_protocol,
                responses_reasoning_history,
                ..Default::default()
            },
        )
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
        let protocol_changed =
            provider != crate::chatgpt::PROVIDER && inference_protocol != previous_protocol;
        let previous_key: Option<String> = existing
            .try_get("api_key_encrypted")
            .map_err(internal_error)?;
        let pool = self.get_pool().await.map_err(internal_error)?;
        if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER
            && (request.api_key.is_some()
                || protocol_changed
                || request.is_active == Some(true)
                || request.is_default == Some(true))
        {
            crate::byok_endpoint::require_endpoint_policy(&pool, &base_url)
                .await
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
        }
        let mut subscription_binding = None;
        if provider == crate::chatgpt::PROVIDER {
            if request.responses_reasoning_history.is_some() {
                return Err(error_response(
                    StatusCode::BAD_REQUEST,
                    "Subscription model reasoning history is provider-managed",
                ));
            }
            if request.api_key.is_some() {
                return Err(error_response_coded(
                    StatusCode::BAD_REQUEST,
                    "Reconnect the subscription connection to rotate credentials",
                    "model_credentials_invalid",
                ));
            }
            if request.is_active == Some(true) || request.is_default == Some(true) {
                let connection = existing
                    .try_get::<Option<String>, _>("connection_id")
                    .map_err(internal_error)?
                    .ok_or_else(|| internal_error("Subscription model has no connection"))?;
                subscription_binding = Some(
                    self.subscriptions
                        .probe(&user_id, &connection, &model)
                        .await?,
                );
            }
        }
        let encrypted_key = if request.api_key.is_some() || protocol_changed {
            let api_key = match request.api_key.as_deref() {
                Some(key) => {
                    validate_user_model_api_key(key)?;
                    key.to_owned()
                }
                None => self
                    .encryptor
                    .decrypt(
                        previous_key
                            .as_deref()
                            .ok_or_else(|| internal_error("Model credential unavailable"))?,
                    )
                    .map_err(internal_error)?,
            };
            if let Err(error) = validate_connectivity_for_protocol(
                &provider,
                &model,
                &api_key,
                Some(&base_url),
                None,
                None,
                inference_protocol,
            )
            .await
            {
                ensure_probed_user_model_is_current(&pool, &user_id, &existing).await?;
                return Err(error.response(&provider, Some(&base_url)));
            }
            Some(if request.api_key.is_some() {
                self.encryptor.encrypt(&api_key).map_err(internal_error)?
            } else {
                previous_key.clone().expect("existing credential validated")
            })
        } else {
            None
        };

        let mut tx = pool.begin().await.map_err(internal_error)?;
        let subscription_snapshot = if let Some((binding, efforts)) = subscription_binding {
            binding.lock_current(&mut tx).await?;
            Some(Self::subscription_thinking_snapshot(
                &binding, &model, efforts,
            )?)
        } else {
            None
        };
        if request.is_default == Some(true) {
            query(
                "UPDATE user_llm_models SET is_default = 0, updated_at = NOW(6) WHERE user_id = ?",
            )
            .bind(&user_id)
            .execute(&mut *tx)
            .await
            .map_err(internal_error)?;
        }
        if encrypted_key.is_some() || responses_reasoning_history != previous_history {
            // MatrixOne cannot type a CASE expression combining NULL and a
            // JSON column. Only touch the probe when the route changes.
            let probe_update = if encrypted_key.is_some() {
                "thinking_probe_json = NULL, "
            } else {
                ""
            };
            let statement = format!(
                "UPDATE user_llm_models SET api_key_encrypted = ?, inference_protocol = ?, responses_reasoning_history = ?, {probe_update}updated_at = NOW(6) WHERE user_id = ? AND model_id = ? AND api_key_encrypted <=> ? AND inference_protocol <=> ? AND responses_reasoning_history <=> ?"
            );
            let updated = query(astra_core::matrixone_statement_with_null_shape(
                sqlx::AssertSqlSafe(statement),
                [
                    encrypted_key.as_ref().or(previous_key.as_ref()).is_some(),
                    inference_protocol.is_some(),
                    responses_reasoning_history.is_some(),
                    previous_key.is_some(),
                    previous_protocol.is_some(),
                    previous_history.is_some(),
                ],
            ))
            .bind(encrypted_key.as_ref().or(previous_key.as_ref()))
            .bind(inference_protocol.map(|protocol| protocol.as_str()))
            .bind(responses_reasoning_history.map(|history| history.as_str()))
            .bind(&user_id)
            .bind(&model_id)
            .bind(&previous_key)
            .bind(previous_protocol.map(|protocol| protocol.as_str()))
            .bind(previous_history.map(|history| history.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(internal_error)?;
            if updated.rows_affected() == 0 {
                return Err(error_response(
                    StatusCode::CONFLICT,
                    "Model changed during check; try again",
                ));
            }
        }
        if let Some(context_window) = request.context_window {
            query("UPDATE user_llm_models SET context_window = ?, updated_at = NOW(6) WHERE user_id = ? AND model_id = ?")
                .bind(context_window)
                .bind(&user_id)
                .bind(&model_id)
                .execute(&mut *tx)
                .await
                .map_err(internal_error)?;
        }
        if let Some(is_active) = request.is_active {
            query(astra_core::matrixone_statement_with_null_shape("UPDATE user_llm_models SET is_active = ?, is_default = CASE WHEN ? = 0 THEN 0 ELSE is_default END, thinking_probe_json=CASE WHEN ? THEN ? ELSE thinking_probe_json END, updated_at = NOW(6) WHERE user_id = ? AND model_id = ?", [subscription_snapshot.as_ref().is_some_and(|value| value.is_some())]))
                .bind(if is_active { 1_i16 } else { 0_i16 })
                .bind(if is_active { 1_i16 } else { 0_i16 })
                .bind(subscription_snapshot.is_some()).bind(subscription_snapshot.as_ref().and_then(|s| s.as_deref()))
                .bind(&user_id)
                .bind(&model_id)
                .execute(&mut *tx)
                .await
                .map_err(internal_error)?;
        }
        if let Some(is_default) = request.is_default {
            query(astra_core::matrixone_statement_with_null_shape("UPDATE user_llm_models SET is_default = ?, is_active = CASE WHEN ? = 1 THEN 1 ELSE is_active END, thinking_probe_json=CASE WHEN ? THEN ? ELSE thinking_probe_json END, updated_at = NOW(6) WHERE user_id = ? AND model_id = ?", [subscription_snapshot.as_ref().is_some_and(|value| value.is_some())]))
                .bind(if is_default { 1_i16 } else { 0_i16 })
                .bind(if is_default { 1_i16 } else { 0_i16 })
                .bind(subscription_snapshot.is_some()).bind(subscription_snapshot.as_ref().and_then(|s| s.as_deref()))
                .bind(&user_id)
                .bind(&model_id)
                .execute(&mut *tx)
                .await
                .map_err(internal_error)?;
        }
        tx.commit().await.map_err(internal_error)?;
        self.get_user_model(user_id, model_id).await
    }

    async fn delete_user_model(
        &self,
        user_id: String,
        model_id: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let result = query("DELETE FROM user_llm_models WHERE user_id = ? AND model_id = ?")
            .bind(user_id)
            .bind(model_id)
            .execute(&pool)
            .await
            .map_err(internal_error)?;
        if result.rows_affected() == 0 {
            return Err(user_model_not_found());
        }
        Ok(())
    }

    async fn check_user_model(
        &self,
        user_id: String,
        model_id: String,
    ) -> Result<UserModelRecord, (StatusCode, Json<ErrorResponse>)> {
        let existing = self
            .user_model_row(&user_id, &model_id)
            .await?
            .ok_or_else(user_model_not_found)?;
        if existing
            .try_get::<String, _>("provider")
            .map_err(internal_error)?
            == crate::chatgpt::PROVIDER
        {
            let connection = existing
                .try_get::<Option<String>, _>("connection_id")
                .map_err(internal_error)?
                .ok_or_else(|| internal_error("Subscription model has no connection"))?;
            let model = existing
                .try_get::<String, _>("model_name")
                .map_err(internal_error)?;
            let (binding, efforts) = self
                .subscriptions
                .probe(&user_id, &connection, &model)
                .await?;
            let snapshot = Self::subscription_thinking_snapshot(&binding, &model, efforts)?;
            let pool = self.get_pool().await.map_err(internal_error)?;
            let mut tx = pool.begin().await.map_err(internal_error)?;
            binding.lock_current(&mut tx).await?;
            query(astra_core::matrixone_statement_with_null_shape("UPDATE user_llm_models SET is_active=1,thinking_probe_json=?,updated_at=NOW(6) WHERE user_id=? AND model_id=?", [snapshot.is_some()]))
                .bind(snapshot).bind(&user_id).bind(&model_id).execute(&mut *tx).await.map_err(internal_error)?;
            tx.commit().await.map_err(internal_error)?;
            return self.get_user_model(user_id, model_id).await;
        }
        let pool = self.get_pool().await.map_err(internal_error)?;
        let row = existing;
        let model: String = row.try_get("model_name").map_err(internal_error)?;
        let provider: String = row.try_get("provider").map_err(internal_error)?;
        let encrypted: String = row.try_get("api_key_encrypted").map_err(internal_error)?;
        let base_url: String = row.try_get("base_url").map_err(internal_error)?;
        let inference_protocol = user_model_inference_protocol(&row).map_err(internal_error)?;
        if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER {
            crate::byok_endpoint::require_endpoint_policy(&pool, &base_url)
                .await
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
        }
        let api_key = self.encryptor.decrypt(&encrypted).map_err(internal_error)?;
        if let Err(error) = validate_connectivity_for_protocol(
            &provider,
            &model,
            &api_key,
            Some(&base_url),
            None,
            None,
            inference_protocol,
        )
        .await
        {
            ensure_probed_user_model_is_current(&pool, &user_id, &row).await?;
            return Err(error.response(&provider, Some(&base_url)));
        }
        let protocol = model_thinking_protocol(inference_protocol, &provider, &base_url, &model);
        let result = probe_thinking_behavior_with_protocol(
            &provider,
            &model,
            &api_key,
            Some(&base_url),
            None,
            Some("high"),
            Some(protocol),
        )
        .await;
        let snapshot = ThinkingProbeSnapshot::new(
            probe_identity(&provider, &base_url, &model, &encrypted, ""),
            protocol,
            &result,
        )
        .with_observed_effort("high")
        .with_previous(
            row.try_get::<Option<String>, _>("thinking_probe_json")
                .map_err(internal_error)?
                .as_deref(),
        );
        let json = serde_json::to_string(&snapshot).map_err(internal_error)?;
        // A check must never publish an observation for a concurrently rotated
        // credential or changed endpoint. No network I/O is held in a DB txn.
        let previous_snapshot = row
            .try_get::<Option<String>, _>("thinking_probe_json")
            .map_err(internal_error)?;
        let updated = query(astra_core::matrixone_statement_with_null_shape("UPDATE user_llm_models SET thinking_probe_json = ?, updated_at = NOW(6) WHERE user_id = ? AND model_id = ? AND provider = ? AND base_url = ? AND model_name = ? AND api_key_encrypted = ? AND inference_protocol <=> ? AND CAST(thinking_probe_json AS CHAR) <=> ?", [inference_protocol.is_some(), previous_snapshot.is_some()]))
            .bind(json).bind(&user_id).bind(&model_id).bind(&provider).bind(&base_url).bind(&model).bind(&encrypted)
            .bind(inference_protocol.map(|protocol| protocol.as_str()))
            .bind(previous_snapshot)
            .execute(&pool).await.map_err(internal_error)?;
        if updated.rows_affected() == 0 {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Model changed during probe; check again",
            ));
        }
        self.get_user_model(user_id, model_id).await
    }

    async fn default_user_model_offering_id(
        &self,
        user_id: String,
    ) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
        if let Some(subject) = self.uc_subject(&user_id).await? {
            return Ok(self.genesis_catalog(&subject).await?.default_offering_id);
        }
        self.default_user_model_offering_id_from_rows(user_id).await
    }

    async fn admit_model_offering(
        &self,
        user_id: String,
        offering_id: String,
    ) -> Result<AdmittedModelExecution, (StatusCode, Json<ErrorResponse>)> {
        if offering_id.starts_with("runner-") {
            return self.admit_device(&user_id, &offering_id).await;
        }
        if let Some(subject) = self.uc_subject(&user_id).await? {
            return self.admit_genesis(&subject, &offering_id).await;
        }
        self.admit_row_model_offerings(&user_id, std::slice::from_ref(&offering_id))
            .await
            .map(|mut executions| {
                executions
                    .pop()
                    .expect("singleton model admission returned no execution")
            })
    }

    async fn admit_model_offerings(
        &self,
        user_id: String,
        offering_ids: Vec<String>,
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        validate_model_admission_batch(&offering_ids)
            .map_err(model_offering_resolution_error_response)?;
        if offering_ids.is_empty() {
            return Ok(Vec::new());
        }
        if offering_ids.iter().any(|id| !id.starts_with("runner-"))
            && let Some(subject) = self.uc_subject(&user_id).await?
        {
            return self
                .admit_uc_offerings(&user_id, &subject, &offering_ids, None)
                .await;
        }
        if offering_ids.iter().any(|id| id.starts_with("runner-")) {
            let mut admitted = Vec::with_capacity(offering_ids.len());
            for offering in offering_ids {
                admitted.push(self.admit_model_offering(user_id.clone(), offering).await?);
            }
            return Ok(admitted);
        }
        self.admit_row_model_offerings(&user_id, &offering_ids)
            .await
    }

    async fn admit_model_selectors(
        &self,
        user_id: String,
        selectors: Vec<ModelSelector>,
    ) -> Result<Vec<AdmittedModelExecution>, (StatusCode, Json<ErrorResponse>)> {
        if selectors.len() > MAX_MODEL_ADMISSION_BATCH {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "model selector batch exceeds the supported limit",
                "model_admission_batch_invalid",
            ));
        }
        if selectors.is_empty() {
            return Ok(Vec::new());
        }
        if !selectors
            .iter()
            .any(|selector| matches!(selector, ModelSelector::ConfiguredName { .. }))
        {
            for selector in &selectors {
                selector.validate().map_err(|detail| {
                    error_response_coded(StatusCode::BAD_REQUEST, detail, "model_selection_invalid")
                })?;
            }
            let offering_ids = selectors
                .iter()
                .map(|selector| match selector {
                    ModelSelector::OfferingId { offering_id } => Ok(offering_id.clone()),
                    ModelSelector::ConfiguredName { .. } => unreachable!(),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let admitted = self
                .admit_model_offerings(user_id, offering_ids.clone())
                .await?;
            validate_model_selector_admissions(&selectors, &offering_ids, None, &admitted)?;
            return Ok(admitted);
        }
        if let Some(subject) = self.uc_subject(&user_id).await? {
            let catalog = self.genesis_catalog(&subject).await?;
            let device = self
                .device_catalog(&user_id, &subject)
                .await
                .unwrap_or_default();
            let mut visible = std::borrow::Cow::Borrowed(&catalog.items);
            if !device.is_empty() {
                visible.to_mut().extend(device);
            }
            let offering_ids = resolve_model_selector_offerings(&selectors, &visible)?;
            validate_model_admission_batch(&offering_ids)
                .map_err(model_offering_resolution_error_response)?;
            let admitted = self
                .admit_uc_offerings(&user_id, &subject, &offering_ids, Some(&catalog))
                .await?;
            validate_model_selector_admissions(
                &selectors,
                &offering_ids,
                Some(&visible),
                &admitted,
            )?;
            return Ok(admitted);
        }
        // `uc_subject` already established that this caller is not mapped to
        // a Genesis identity. Materialize the normal authorized catalog
        // directly instead of calling `list_models`, which would repeat the
        // same identity lookup before reading the catalog.
        let deployment_allowed = self.allows_deployment_models(user_id.clone()).await?;
        let catalog = self
            .list_models_with_deployment_access(user_id.clone(), false, deployment_allowed)
            .await?;
        let offering_ids = resolve_model_selector_offerings(&selectors, &catalog)?;
        let admitted = self
            .admit_row_model_offerings_with_access(&user_id, &offering_ids, deployment_allowed)
            .await?;
        validate_model_selector_admissions(&selectors, &offering_ids, Some(&catalog), &admitted)?;
        Ok(admitted)
    }

    async fn create_model(
        &self,
        user_id: String,
        request: ModelCreateRequestData,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        if let Some(quirks) = &request.quirks {
            validate_inference_config(&request.provider, quirks)
                .map_err(|message| error_response(StatusCode::BAD_REQUEST, message))?;
            normalize_model_request_headers(quirks.request_headers.as_ref())
                .map_err(|message| error_response(StatusCode::BAD_REQUEST, message))?;
        }
        if request.provider == crate::chatgpt::PROVIDER {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "ChatGPT subscriptions must be linked to a personal model connection",
                "model_connection_required",
            ));
        }
        if let Some(pricing) = request.pricing.as_ref() {
            pricing
                .validate()
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
        }
        let pool = self.get_pool().await.map_err(internal_error)?;
        let context_window = require_create_context_window(request.context_window)?;

        let existing =
            query("SELECT model_id FROM infra_llm_models WHERE model_name = ? AND provider = ?")
                .bind(&request.name)
                .bind(&request.provider)
                .fetch_optional(&pool)
                .await
                .map_err(internal_error)?;
        if existing.is_some() {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                format!(
                    "Model '{}' ({}) already exists",
                    request.name, request.provider
                ),
            ));
        }

        let model_id = Uuid::new_v4().to_string();
        let encrypted_key = self
            .encryptor
            .encrypt(&request.api_key)
            .map_err(internal_error)?;
        let base_url = request
            .base_url
            .or_else(|| resolve_provider_base_url(&request.provider));

        // Prefer the wire-level name for connectivity + thinking probes so
        // alias rows (name=deepseek-v4-pro-anthropic, wire=deepseek-v4-pro)
        // probe with a valid upstream id. Falls back to the local name when
        // no alias is configured.
        let probe_name = request
            .quirks
            .as_ref()
            .and_then(|q| q.wire_model_name.as_deref())
            .unwrap_or(&request.name);
        validate_connectivity_for_protocol(
            &request.provider,
            probe_name,
            &request.api_key,
            base_url.as_deref(),
            request
                .quirks
                .as_ref()
                .and_then(|q| q.probe_headers.as_ref()),
            request
                .quirks
                .as_ref()
                .and_then(|q| q.probe_endpoint.as_deref()),
            request.quirks.as_ref().and_then(|q| q.inference_protocol),
        )
        .await
        .map_err(|error| error.response(&request.provider, base_url.as_deref()))?;

        let input_mod = serde_json::to_string(&request.input_modalities)
            .unwrap_or_else(|_| r#"["text"]"#.to_string());
        let output_mod = serde_json::to_string(&request.output_modalities)
            .unwrap_or_else(|_| r#"["text"]"#.to_string());
        let supported = serde_json::to_string(&request.supported_parameters)
            .unwrap_or_else(|_| "[]".to_string());
        let pricing = request
            .pricing
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(internal_error)?
            .unwrap_or_else(|| "{}".to_string());
        let tags = serde_json::to_string(&request.tags).unwrap_or_else(|_| "[]".to_string());
        let quirks = request
            .quirks
            .as_ref()
            .map(|q| serde_json::to_string(q).unwrap_or_else(|_| "{}".to_string()))
            .unwrap_or_else(|| "{}".to_string());

        query(
            "INSERT INTO infra_llm_models \
             (model_id, model_name, provider, api_key_encrypted, base_url, description, \
              is_active, context_window, max_completion_tokens, input_modalities, output_modalities, \
              supported_parameters, pricing, architecture, tags, quirks, \
              created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(6), NOW(6))",
        )
        .bind(&model_id)
        .bind(&request.name)
        .bind(&request.provider)
        .bind(&encrypted_key)
        .bind(&base_url)
        .bind(&request.description)
        .bind(1_i16)
        .bind(context_window)
        .bind(request.max_completion_tokens)
        .bind(&input_mod)
        .bind(&output_mod)
        .bind(&supported)
        .bind(&pricing)
        .bind(&request.architecture)
        .bind(&tags)
        .bind(&quirks)
        .bind(&user_id)
        .execute(&pool)
        .await
        .map_err(internal_error)?;
        invalidate_active_llm_model_resolution_cache();
        self.invalidate_catalog_revision_cache();

        // Thinking probe is NOT run during create — it's a separate
        // concern triggered by `model check`.  create_model only validates
        // connectivity; thinking observations remain absent until explicitly probed.

        let select_sql = format!(
            "SELECT {} FROM infra_llm_models WHERE model_id = ?",
            MODEL_SELECT_COLS
        );
        let row = query(sqlx::AssertSqlSafe(select_sql))
            .bind(&model_id)
            .fetch_one(&pool)
            .await
            .map_err(internal_error)?;

        let mut record = Self::model_record_from_row(row)?;
        record.connectivity = Some("ok".to_string());
        Ok(record)
    }

    async fn list_models(
        &self,
        user_id: String,
        is_admin: bool,
    ) -> Result<Vec<ModelListItem>, (StatusCode, Json<ErrorResponse>)> {
        if let Some(subject) = self.uc_subject(&user_id).await? {
            return Ok(self.uc_user_model_catalog(&user_id, &subject).await?.items);
        }
        let deployment_allowed = is_admin || self.allows_deployment_models(user_id.clone()).await?;
        self.list_models_with_deployment_access(user_id, is_admin, deployment_allowed)
            .await
    }

    async fn list_models_page(
        &self,
        user_id: String,
        is_admin: bool,
        limit: u32,
        cursor: Option<ModelListCursor>,
    ) -> Result<ModelListPage, (StatusCode, Json<ErrorResponse>)> {
        if !is_admin && !user_id.is_empty() {
            let items = self.list_models(user_id, false).await?;
            return model_list_page_from_items(items, limit, cursor);
        }
        let limit = validate_model_list_limit(limit);
        let cursor = cursor
            .as_ref()
            .map(validate_model_list_cursor)
            .transpose()?;
        let pool = self.get_pool().await.map_err(internal_error)?;

        let visibility = if is_admin { "1 = 1" } else { "is_active = 1" };
        let count_sql =
            format!("SELECT COUNT(*) AS total FROM infra_llm_models WHERE {visibility}");
        let total_i64: i64 = query(sqlx::AssertSqlSafe(count_sql))
            .fetch_one(&pool)
            .await
            .map_err(internal_error)?
            .try_get("total")
            .map_err(internal_error)?;
        let total = u32::try_from(total_i64)
            .map_err(|error| internal_error(format!("model list total exceeds u32: {error}")))?;

        let cursor_sql = cursor.as_ref().map_or("", |_| MODEL_LIST_CURSOR_SQL);
        let sql = format!(
            "SELECT {} FROM infra_llm_models WHERE {}{}{}",
            MODEL_LIST_SELECT_COLS, visibility, cursor_sql, MODEL_LIST_ORDER_SQL
        );
        let mut list_query = query(sqlx::AssertSqlSafe(sql));
        if let Some(cursor) = &cursor {
            list_query = list_query
                .bind(&cursor.provider)
                .bind(&cursor.provider)
                .bind(&cursor.model_name)
                .bind(&cursor.provider)
                .bind(&cursor.model_name)
                .bind(&cursor.model_id);
        }
        let rows = list_query
            .bind(model_list_query_limit(limit))
            .fetch_all(&pool)
            .await
            .map_err(internal_error)?;

        let mut items = rows
            .iter()
            .map(Self::model_list_item_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = items.len() > limit as usize;
        if has_more {
            items.truncate(limit as usize);
        }
        let next_cursor = if has_more {
            items.last().map(model_list_cursor_from_item).transpose()?
        } else {
            None
        };
        Ok(ModelListPage {
            items,
            next_cursor,
            limit,
            total,
        })
    }

    async fn model_catalog_revision(
        &self,
        user_id: String,
        is_admin: bool,
    ) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
        if !is_admin && !user_id.is_empty() {
            return Ok(model_catalog_revision(
                &self.list_models(user_id, false).await?,
            ));
        }
        let pool = self.get_pool().await.map_err(internal_error)?;
        let visibility = if is_admin { "1 = 1" } else { "is_active = 1" };
        let fingerprint_sql = format!(
            "SELECT COUNT(*) AS total, \
                    CAST(MIN(updated_at) AS CHAR) AS min_updated_at, \
                    CAST(MAX(updated_at) AS CHAR) AS max_updated_at \
             FROM infra_llm_models WHERE {visibility}"
        );
        let row = query(sqlx::AssertSqlSafe(fingerprint_sql))
            .fetch_one(&pool)
            .await
            .map_err(internal_error)?;
        let fingerprint = CatalogRevisionFingerprint {
            total: row.try_get("total").map_err(internal_error)?,
            min_updated_at: row.try_get("min_updated_at").map_err(internal_error)?,
            max_updated_at: row.try_get("max_updated_at").map_err(internal_error)?,
        };
        if let Some(cached) = self
            .catalog_revision_cache
            .lock()
            .expect("catalog revision cache lock poisoned")
            .get(&is_admin)
            .filter(|cached| cached.fingerprint == fingerprint)
        {
            return Ok(cached.revision.clone());
        }

        // The fingerprint is cheap and changes on every catalog mutation made
        // through this service. Only a new fingerprint pays the full
        // canonical serialization cost; page drains therefore stay O(pages),
        // not O(rows × pages).
        let items = self.list_models(String::new(), is_admin).await?;
        let revision = model_catalog_revision(&items);
        self.catalog_revision_cache
            .lock()
            .expect("catalog revision cache lock poisoned")
            .insert(
                is_admin,
                CachedCatalogRevision {
                    fingerprint,
                    revision: revision.clone(),
                },
            );
        Ok(revision)
    }

    async fn get_model(
        &self,
        model_name: String,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let sql = format!(
            "SELECT {} FROM infra_llm_models WHERE model_name = ?",
            MODEL_SELECT_COLS
        );
        let row = query(sqlx::AssertSqlSafe(sql))
            .bind(&model_name)
            .fetch_optional(&pool)
            .await
            .map_err(internal_error)?;
        let row = row.ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Model '{}' not found", model_name),
            )
        })?;
        Self::model_record_from_row(row)
    }

    async fn resolve_model_offering(
        &self,
        offering_id: String,
    ) -> Result<ResolvedModelOffering, (StatusCode, Json<ErrorResponse>)> {
        resolve_active_llm_offering(
            &self.matrixone,
            self.encryptor.as_ref(),
            &offering_id,
            self.pool.as_ref().map(SharedPool::get),
        )
        .await
        .map_err(model_offering_resolution_error_response)
    }

    async fn revalidate_model_offering(
        &self,
        offering_id: String,
    ) -> Result<ResolvedModelOffering, (StatusCode, Json<ErrorResponse>)> {
        revalidate_active_llm_offering(
            &self.matrixone,
            self.encryptor.as_ref(),
            &offering_id,
            self.pool.as_ref().map(SharedPool::get),
        )
        .await
        .map_err(model_offering_resolution_error_response)
    }

    async fn update_model(
        &self,
        model_name: String,
        request: ModelUpdateRequestData,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        if let Some(pricing) = request.pricing.as_ref() {
            pricing
                .validate()
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
        }
        validate_update_context_window(request.context_window)?;
        let pool = self.get_pool().await.map_err(internal_error)?;
        let existing = query(sqlx::AssertSqlSafe(format!(
            "SELECT {MODEL_SELECT_COLS}, CAST(updated_at AS CHAR) AS configuration_updated_at \
             FROM infra_llm_models WHERE model_name = ?"
        )))
        .bind(&model_name)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Model '{}' not found", model_name),
            )
        })?;
        let model_id: String = existing.try_get("model_id").map_err(internal_error)?;
        let updated_at: String = existing
            .try_get("configuration_updated_at")
            .map_err(internal_error)?;
        let stored_provider: String = existing.try_get("provider").map_err(internal_error)?;
        let stored_base_url: Option<String> =
            existing.try_get("base_url").map_err(internal_error)?;
        let stored_encrypted: Option<String> = existing
            .try_get("api_key_encrypted")
            .map_err(internal_error)?;
        let stored_quirks_json: String = existing.try_get("quirks_json").map_err(internal_error)?;
        // Quirks are a complete replacement. Only decode the stored object
        // when no replacement was supplied; the raw stored JSON still fences
        // the update so an explicit correction cannot bypass concurrent edits.
        let stored_quirks;
        let quirks = if let Some(quirks) = request.quirks.as_ref() {
            quirks
        } else {
            stored_quirks = parse_json_column::<QuirksData>("quirks_json", &stored_quirks_json)
                .map_err(internal_error)?;
            &stored_quirks
        };
        let provider = request.provider.as_deref().unwrap_or(&stored_provider);
        validate_inference_config(provider, quirks)
            .map_err(|message| error_response(StatusCode::BAD_REQUEST, message))?;
        // A malformed legacy configuration must not prevent an administrator
        // from disabling the model. Replacements and reactivation still fail
        // closed before the configuration can be used.
        if request.is_active != Some(false) || request.quirks.is_some() {
            normalize_model_request_headers(quirks.request_headers.as_ref())
                .map_err(|message| error_response(StatusCode::BAD_REQUEST, message))?;
        }
        let base_url = request.base_url.as_deref().or(stored_base_url.as_deref());
        let probe_name = quirks.wire_model_name.as_deref().unwrap_or(&model_name);
        let encrypted = if let Some(api_key) = request.api_key.as_deref() {
            let encrypted = match stored_encrypted.as_deref() {
                Some(ciphertext)
                    if self.encryptor.decrypt(ciphertext).ok().as_deref() == Some(api_key) =>
                {
                    ciphertext.to_owned()
                }
                _ => self.encryptor.encrypt(api_key).map_err(internal_error)?,
            };
            Some(encrypted)
        } else {
            None
        };

        // Re-supplying an unchanged identity must preserve the existing probe
        // and its configuration-bound evidence. An unreadable key is replaceable.
        let replacement_quirks = request.quirks.as_ref().filter(|replacement| {
            parse_json_column::<QuirksData>("quirks_json", &stored_quirks_json)
                .ok()
                .as_ref()
                != Some(*replacement)
        });
        let identity_changed = encrypted
            .as_deref()
            .is_some_and(|value| Some(value) != stored_encrypted.as_deref())
            || request
                .provider
                .as_deref()
                .is_some_and(|value| value != stored_provider)
            || request.base_url.as_deref().is_some_and(|value| {
                !unchanged_probe_endpoint(&stored_provider, stored_base_url.as_deref(), value)
            })
            || replacement_quirks.is_some();
        let connectivity = if let Some(api_key) = request.api_key.as_deref() {
            if let Err(error) = validate_connectivity_for_protocol(
                provider,
                probe_name,
                api_key,
                base_url,
                quirks.probe_headers.as_ref(),
                quirks.probe_endpoint.as_deref(),
                quirks.inference_protocol,
            )
            .await
            {
                ensure_probed_admin_model_is_current(&pool, &existing, &model_name).await?;
                return Err(error.response(provider, base_url));
            }
            Some("ok".to_string())
        } else {
            None
        };
        // Activation is an explicit configuration decision. A probe is an
        // observation and must not disable (or reactivate) an existing model.
        let active = request.is_active.map(i16::from);
        let mut update = QueryBuilder::<sqlx::MySql>::new("UPDATE infra_llm_models SET ");
        let mut changed = false;
        {
            let mut fields = update.separated(", ");
            macro_rules! update_field {
                ($value:expr, $column:literal) => {
                    if let Some(value) = $value {
                        fields
                            .push(concat!($column, " = "))
                            .push_bind_unseparated(value);
                        changed = true;
                    }
                };
                ($value:expr, $column:literal, json) => {
                    if let Some(value) = $value {
                        fields.push(concat!($column, " = ")).push_bind_unseparated(
                            serde_json::to_string(value).map_err(internal_error)?,
                        );
                        changed = true;
                    }
                };
            }
            update_field!(encrypted.as_ref(), "api_key_encrypted");
            update_field!(request.provider.as_ref(), "provider");
            update_field!(request.base_url.as_ref(), "base_url");
            update_field!(request.description.as_ref(), "description");
            update_field!(request.context_window.as_ref(), "context_window");
            update_field!(
                request.max_completion_tokens.as_ref(),
                "max_completion_tokens"
            );
            update_field!(request.architecture.as_ref(), "architecture");
            update_field!(request.input_modalities.as_ref(), "input_modalities", json);
            update_field!(
                request.output_modalities.as_ref(),
                "output_modalities",
                json
            );
            update_field!(
                request.supported_parameters.as_ref(),
                "supported_parameters",
                json
            );
            update_field!(request.pricing.as_ref(), "pricing", json);
            update_field!(request.tags.as_ref(), "tags", json);
            update_field!(replacement_quirks, "quirks", json);
            update_field!(active.as_ref(), "is_active");
            if !changed {
                return Self::model_record_from_row(existing);
            }
            if identity_changed {
                fields.push("thinking_probe_json = NULL");
            }
            fields.push("updated_at = NOW(6)");
        }
        update
            .push(" WHERE model_id = ")
            .push_bind(&model_id)
            .push(" AND model_name = ")
            .push_bind(&model_name)
            .push(" AND CAST(updated_at AS CHAR) = ")
            .push_bind(&updated_at)
            .push(" AND provider = ")
            .push_bind(&stored_provider)
            .push(" AND base_url <=> ")
            .push_bind(stored_base_url.as_deref())
            .push(" AND api_key_encrypted <=> ")
            .push_bind(stored_encrypted.as_deref())
            .push(" AND CAST(quirks AS CHAR) = ")
            .push_bind(&stored_quirks_json);

        // Network validation completes before taking a write lock. Commit all
        // fields and observation invalidation together, then read this commit's
        // response before releasing the row to another writer.
        let mut connection = crate::CancellationSafePoolConnection::acquire(&pool)
            .await
            .map_err(internal_error)?;
        let mut tx = connection.begin().await.map_err(internal_error)?;
        let updated = update
            .build()
            .execute(&mut *tx)
            .await
            .map_err(internal_error)?;
        if updated.rows_affected() == 0 {
            tx.rollback().await.map_err(internal_error)?;
            connection.release();
            invalidate_active_llm_model_resolution_cache();
            self.invalidate_catalog_revision_cache();
            return Err(error_response(
                StatusCode::CONFLICT,
                "Model changed during update; refresh and retry",
            ));
        }
        let row = query(sqlx::AssertSqlSafe(format!(
            "SELECT {MODEL_SELECT_COLS} FROM infra_llm_models WHERE model_id = ?"
        )))
        .bind(&model_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal_error)?;
        let mut record = Self::model_record_from_row(row)?;
        record.connectivity = connectivity;
        tx.commit().await.map_err(internal_error)?;
        connection.release();
        invalidate_active_llm_model_resolution_cache();
        self.invalidate_catalog_revision_cache();
        Ok(record)
    }

    async fn delete_model(
        &self,
        model_name: String,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let deleted = query("DELETE FROM infra_llm_models WHERE model_name = ?")
            .bind(&model_name)
            .execute(&pool)
            .await
            .map_err(internal_error)?;
        invalidate_active_llm_model_resolution_cache();
        self.invalidate_catalog_revision_cache();
        if deleted.rows_affected() == 0 {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                format!("Model '{}' not found", model_name),
            ));
        }
        Ok(())
    }

    async fn check_model(
        &self,
        model_name: String,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        invalidate_active_llm_model_resolution_cache();
        let row = query(
            "SELECT model_id, api_key_encrypted, provider, base_url, \
                    CAST(quirks AS CHAR) AS quirks_json, CAST(thinking_probe_json AS CHAR) AS thinking_probe_json, \
                    CAST(updated_at AS CHAR) AS configuration_updated_at \
             FROM infra_llm_models WHERE model_name = ?",
        )
        .bind(&model_name)
        .fetch_optional(&pool)
        .await
        .map_err(internal_error)?;
        let row = row.ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("Model '{}' not found", model_name),
            )
        })?;

        let model_id: String = row.try_get("model_id").map_err(internal_error)?;
        let updated_at: String = row
            .try_get("configuration_updated_at")
            .map_err(internal_error)?;
        let encrypted: String = row.try_get("api_key_encrypted").map_err(internal_error)?;
        let provider: String = row.try_get("provider").map_err(internal_error)?;
        let base_url: Option<String> = row.try_get("base_url").map_err(internal_error)?;
        let quirks_json: String = row.try_get("quirks_json").map_err(internal_error)?;
        let quirks: QuirksData =
            parse_json_column("quirks_json", &quirks_json).map_err(internal_error)?;
        validate_inference_config(&provider, &quirks)
            .map_err(|message| error_response(StatusCode::BAD_REQUEST, message))?;
        // For probes we send the UPSTREAM name (wire_model_name override)
        // rather than the local row name, so the probe actually reaches a
        // valid upstream model id. Without this, alias rows like
        // `deepseek-v4-pro-anthropic` fail connectivity with 400 "unknown
        // model" even though the upstream is reachable.
        let probe_name: String = quirks
            .wire_model_name
            .clone()
            .unwrap_or_else(|| model_name.clone());

        let api_key = self.encryptor.decrypt(&encrypted).map_err(internal_error)?;

        // Phase 1: connectivity probe
        if let Err(error) = validate_connectivity_for_protocol(
            &provider,
            &probe_name,
            &api_key,
            base_url.as_deref(),
            quirks.probe_headers.as_ref(),
            quirks.probe_endpoint.as_deref(),
            quirks.inference_protocol,
        )
        .await
        {
            // A failure belongs to the checked configuration and must not
            // change activation or blame a newer route.
            ensure_probed_admin_model_is_current(&pool, &row, &model_name).await?;
            return Err(error.response(&provider, base_url.as_deref()));
        }

        // A network result belongs to the row and configuration checked, not
        // whatever configuration is installed when the request completes.
        let updated = query(
            "UPDATE infra_llm_models SET is_active = ?, updated_at = NOW(6) WHERE model_id = ? \
             AND model_name = ? AND provider = ? AND base_url <=> ? \
             AND api_key_encrypted = ? AND CAST(quirks AS CHAR) = ? AND CAST(updated_at AS CHAR) = ?",
        )
        .bind(1_i16)
        .bind(&model_id)
        .bind(&model_name)
        .bind(&provider)
        .bind(base_url.as_deref())
        .bind(&encrypted)
        .bind(&quirks_json)
        .bind(&updated_at)
        .execute(&pool)
        .await
        .map_err(internal_error)?;
        if updated.rows_affected() == 0 {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Model changed during connectivity check; check again",
            ));
        }

        invalidate_active_llm_model_resolution_cache();
        self.invalidate_catalog_revision_cache();

        // Phase 2: two-phase thinking behavior probe (only when connected)
        {
            let protocol = offering_thinking_protocol(
                &quirks,
                &provider,
                base_url.as_deref().unwrap_or("https://api.openai.com/v1"),
                &probe_name,
            );
            let probe_effort = quirks
                .supported_reasoning_efforts
                .as_ref()
                .and_then(|efforts| efforts.iter().find(|effort| effort.as_str() != "none"))
                .map(String::as_str)
                .unwrap_or("high");
            let result = probe_thinking_behavior_with_protocol(
                &provider,
                &probe_name,
                &api_key,
                base_url.as_deref(),
                quirks.probe_headers.as_ref(),
                Some(probe_effort),
                Some(protocol),
            )
            .await;
            let snapshot = ThinkingProbeSnapshot::new(
                probe_identity(
                    &provider,
                    base_url.as_deref().unwrap_or("https://api.openai.com/v1"),
                    &probe_name,
                    &encrypted,
                    &quirks_json,
                ),
                protocol,
                &result,
            )
            .with_observed_effort(probe_effort)
            .with_previous(
                row.try_get::<Option<String>, _>("thinking_probe_json")
                    .map_err(internal_error)?
                    .as_deref(),
            );
            let snapshot_json = serde_json::to_string(&snapshot).map_err(internal_error)?;
            // The bound snapshot owns both capability and the latest error.
            let updated = query(
                "UPDATE infra_llm_models SET thinking_probe_json = ?, updated_at = NOW(6) WHERE model_id = ? AND model_name = ? \
                 AND provider = ? AND base_url <=> ? AND api_key_encrypted = ? AND CAST(quirks AS CHAR) = ? AND CAST(thinking_probe_json AS CHAR) <=> ?",
            )
            .bind(snapshot_json)
            .bind(&model_id)
            .bind(&model_name)
            .bind(&provider)
            .bind(base_url.as_deref())
            .bind(&encrypted)
            .bind(&quirks_json)
            .bind(row.try_get::<Option<String>, _>("thinking_probe_json").map_err(internal_error)?)
            .execute(&pool)
            .await.map_err(internal_error)?;
            if updated.rows_affected() == 0 {
                return Err(error_response(
                    StatusCode::CONFLICT,
                    "Model changed during probe; check again",
                ));
            }
            invalidate_active_llm_model_resolution_cache();
            self.invalidate_catalog_revision_cache();
        }

        let sql = format!(
            "SELECT {} FROM infra_llm_models WHERE model_id = ? AND model_name = ? \
             AND provider = ? AND base_url <=> ? AND api_key_encrypted = ? AND CAST(quirks AS CHAR) = ?",
            MODEL_SELECT_COLS
        );
        let result_row = query(sqlx::AssertSqlSafe(sql))
            .bind(&model_id)
            .bind(&model_name)
            .bind(&provider)
            .bind(base_url.as_deref())
            .bind(&encrypted)
            .bind(&quirks_json)
            .fetch_optional(&pool)
            .await
            .map_err(internal_error)?
            .ok_or_else(|| {
                error_response(
                    StatusCode::CONFLICT,
                    "Model changed during check; check again",
                )
            })?;

        let mut record = Self::model_record_from_row(result_row)?;
        record.connectivity = Some("ok".to_string());
        invalidate_active_llm_model_resolution_cache();
        self.invalidate_catalog_revision_cache();
        Ok(record)
    }
}

// ── Helpers ──────────────────────────────────────────────────────────────────

pub fn resolve_provider_base_url(provider: &str) -> Option<String> {
    match provider {
        "openai" => Some("https://api.openai.com/v1".to_string()),
        "anthropic" => None,
        "typesafe" => Some("https://api.typesafe.ai".to_string()),
        _ => None,
    }
}

fn user_byok_base_url(
    provider: &str,
    requested: Option<&str>,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    match (provider, requested) {
        (crate::byok_endpoint::COMPATIBLE_PROVIDER, Some(raw)) => {
            Ok(crate::byok_endpoint::parse_endpoint(raw)
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?
                .as_str()
                .trim_end_matches('/')
                .to_string())
        }
        (crate::byok_endpoint::COMPATIBLE_PROVIDER, None) => Err(error_response(
            StatusCode::BAD_REQUEST,
            "base_url is required for OpenAI-compatible",
        )),
        (_, Some(_)) => Err(error_response(
            StatusCode::BAD_REQUEST,
            "Use provider openai-compatible to configure a custom base_url",
        )),
        ("openai", None) => Ok(OPENAI_BYOK_BASE_URL.into()),
        ("anthropic", None) => Ok("https://api.anthropic.com".into()),
        ("deepseek", None) => Ok("https://api.deepseek.com".into()),
        (_, None) => Err(error_response(
            StatusCode::BAD_REQUEST,
            format!(
                "Unsupported BYOK provider '{provider}'. Supported providers: openai, anthropic, deepseek, openai-compatible"
            ),
        )),
    }
}

fn validate_user_model_identifier(
    field: &str,
    value: &str,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let value = value.trim();
    if value.is_empty() || value.len() > 100 || value.chars().any(char::is_control) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("{field} must contain 1 to 100 non-control characters"),
        ));
    }
    Ok(value.to_string())
}

fn validate_user_model_api_key(api_key: &str) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if api_key.is_empty()
        || api_key.len() > 8_192
        || api_key.trim() != api_key
        || api_key.chars().any(char::is_control)
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "api_key must be a non-empty credential without surrounding whitespace or control characters",
        ));
    }
    Ok(())
}

fn model_not_saved(
    (status, Json(mut error)): (StatusCode, Json<ErrorResponse>),
) -> (StatusCode, Json<ErrorResponse>) {
    let metadata = error.metadata.get_or_insert_with(|| serde_json::json!({}));
    if let Some(metadata) = metadata.as_object_mut() {
        metadata.insert("model_saved".into(), serde_json::json!(false));
    }
    (status, Json(error))
}

fn user_model_not_found() -> (StatusCode, Json<ErrorResponse>) {
    error_response(StatusCode::NOT_FOUND, "User model not found")
}

/// Full URL for a minimal Anthropic Messages API probe (`POST`, JSON body).
///
/// - Official Anthropic: `https://api.anthropic.com` → `.../v1/messages`.
/// - Custom roots (e.g. MiniMax China `https://api.minimaxi.com/anthropic`): append `/v1/messages`.
/// - If the base already ends with `/v1` (some clients), append `/messages` only.
fn anthropic_messages_probe_url(base_url: Option<&str>) -> String {
    const DEFAULT: &str = "https://api.anthropic.com";
    let base = base_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT)
        .trim_end_matches('/')
        .to_string();
    if base.ends_with("/v1") {
        format!("{}/messages", base)
    } else {
        format!("{}/v1/messages", base)
    }
}

fn bedrock_converse_probe_url(base_url: &str, model_name: &str) -> Result<String, ()> {
    let mut url = reqwest::Url::parse(base_url).map_err(|_| ())?;
    {
        let mut segments = url.path_segments_mut().map_err(|_| ())?;
        segments.pop_if_empty();
        segments.push("model");
        segments.push(model_name);
        segments.push("converse");
    }
    Ok(url.to_string())
}

#[derive(Debug)]
enum ModelProbeError {
    Configuration(String),
    Network(String),
    Timeout,
    Response(&'static str),
    Authentication,
    ProviderQuota,
    /// Status to return to our caller for a semantic SSE error, not the
    /// upstream HTTP status (the stream itself was HTTP 200).
    Provider(StatusCode),
    Http(StatusCode),
}

impl ModelProbeError {
    fn responses(
        failure: astra_core::model_wire::responses::ResponsesStreamError,
        direct_provider: bool,
    ) -> Self {
        if direct_provider {
            match failure.access_error_kind() {
                Some(astra_core::ErrorKind::Auth) => return Self::Authentication,
                Some(astra_core::ErrorKind::ProviderQuotaExhausted) => return Self::ProviderQuota,
                _ => {}
            }
        }
        failure
            .mapped()
            .and_then(|(_, status)| StatusCode::from_u16(status).ok())
            .map(Self::Provider)
            .unwrap_or_else(|| match failure {
                astra_core::model_wire::responses::ResponsesStreamError::Provider(_) => {
                    Self::Response("Model provider rejected the check request")
                }
                _ => Self::Response("Model check did not produce a complete response"),
            })
    }

    fn transport(error: reqwest::Error) -> Self {
        // URLs, proxy credentials and provider errors must not escape through
        // reqwest's Display or its source chain.
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        let mut io_kind = None;
        let mut tls = false;
        for _ in 0..16 {
            let Some(cause) = source else { break };
            if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                io_kind = Some(io.kind());
                if let Some(inner) = io.get_ref() {
                    source = Some(inner);
                    continue;
                }
            }
            tls |= cause.downcast_ref::<rustls::Error>().is_some();
            source = cause.source();
        }
        tracing::warn!(
            timeout = error.is_timeout(),
            connect = error.is_connect(),
            tls_detected = tls,
            ?io_kind,
            "model probe transport failed"
        );
        if error.is_timeout() {
            Self::Timeout
        } else if error.is_builder() {
            Self::Configuration("Invalid model endpoint or request configuration".into())
        } else if tls {
            Self::Network("TLS connection failed; check the Server's certificates and proxy".into())
        } else if io_kind == Some(std::io::ErrorKind::ConnectionRefused) {
            Self::Network("Connection refused; check the Server's network and proxy".into())
        } else if error.is_connect() {
            Self::Network("Could not connect (check DNS, proxy, network and TLS)".into())
        } else {
            Self::Network("Connection or response stream was interrupted".into())
        }
    }

    fn response(self, provider: &str, base_url: Option<&str>) -> (StatusCode, Json<ErrorResponse>) {
        let (status, code) = match &self {
            Self::Configuration(_) => (StatusCode::BAD_REQUEST, "model_probe_configuration"),
            Self::Network(_) => (StatusCode::BAD_GATEWAY, "model_probe_network"),
            Self::Timeout => (StatusCode::GATEWAY_TIMEOUT, "model_probe_timeout"),
            Self::Response(_) => (StatusCode::BAD_GATEWAY, "model_probe_response"),
            Self::Authentication => (StatusCode::BAD_REQUEST, "model_probe_credentials_or_access"),
            Self::ProviderQuota | Self::Http(StatusCode::PAYMENT_REQUIRED) => {
                (StatusCode::BAD_REQUEST, "model_probe_quota_exhausted")
            }
            Self::Http(status) | Self::Provider(status)
                if *status == StatusCode::TOO_MANY_REQUESTS =>
            {
                (StatusCode::TOO_MANY_REQUESTS, "model_probe_rate_limited")
            }
            Self::Http(status) | Self::Provider(status)
                if *status == StatusCode::REQUEST_TIMEOUT =>
            {
                (StatusCode::GATEWAY_TIMEOUT, "model_probe_timeout")
            }
            Self::Http(status) | Self::Provider(status)
                if *status == StatusCode::UNAUTHORIZED || *status == StatusCode::FORBIDDEN =>
            {
                (StatusCode::BAD_REQUEST, "model_probe_credentials_or_access")
            }
            Self::Http(status) | Self::Provider(status) if status.is_client_error() => {
                (StatusCode::BAD_REQUEST, "model_probe_request_rejected")
            }
            Self::Http(_) | Self::Provider(_) => (StatusCode::BAD_GATEWAY, "model_probe_upstream"),
        };
        let mut detail = self.to_string();
        if matches!(self, Self::Network(_) | Self::Timeout) {
            if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER {
                let route = base_url
                    .and_then(|url| reqwest::Url::parse(url).ok())
                    .and_then(|url| astra_core::net::configured_https_proxy_url_for(&url).ok());
                if let Some(proxy) = route {
                    detail.push_str(if proxy.is_some() {
                        ". Server route: configured HTTPS proxy"
                    } else {
                        ". Server route: direct connection"
                    });
                }
            } else {
                detail.push_str(
                    ". Server route follows its HTTPS_PROXY/ALL_PROXY and NO_PROXY settings",
                );
            }
        }
        error_response_coded(status, detail, code)
    }
}

impl std::fmt::Display for ModelProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Configuration(message) | Self::Network(message) => f.write_str(message),
            Self::Timeout => f.write_str("Model check timed out"),
            Self::Response(message) => f.write_str(message),
            Self::Authentication => f.write_str("Model provider rejected its credentials"),
            Self::ProviderQuota => {
                f.write_str("Model provider account balance or quota is exhausted")
            }
            Self::Provider(status) if *status == StatusCode::TOO_MANY_REQUESTS => {
                f.write_str("Model provider rate limit; try again later")
            }
            Self::Provider(_) => f.write_str("Model provider rejected the check request"),
            Self::Http(status)
                if *status == StatusCode::UNAUTHORIZED || *status == StatusCode::FORBIDDEN =>
            {
                write!(
                    f,
                    "HTTP {status}: provider rejected credentials or model access"
                )
            }
            Self::Http(StatusCode::PAYMENT_REQUIRED) => {
                f.write_str("HTTP 402: check the provider account balance and billing limits")
            }
            Self::Http(status) if *status == StatusCode::NOT_FOUND => {
                write!(
                    f,
                    "HTTP {status}: provider could not find the model or endpoint"
                )
            }
            Self::Http(status) if *status == StatusCode::TOO_MANY_REQUESTS => {
                write!(f, "HTTP {status}: provider rate limit; try again later")
            }
            Self::Http(status) => write!(f, "HTTP {status}: provider rejected the model check"),
        }
    }
}

const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

fn connectivity_timeout(seconds: Option<&str>) -> Duration {
    seconds
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|seconds| (1..=60).contains(seconds))
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_PROBE_TIMEOUT)
}

async fn probe_responses(
    timeout: Duration,
    client: &reqwest::Client,
    url: &str,
    model: &str,
    api_key: &str,
    headers: Option<&Map<String, Value>>,
    effort: Option<&str>,
) -> Result<astra_core::model_wire::responses::ResponseOutput, ModelProbeError> {
    use futures_util::StreamExt;
    tokio::time::timeout(timeout, async {
        let mut body = astra_core::model_wire::responses::request(
            model,
            &[serde_json::json!({"role":"user","content":"Calculate 17 * 23 and reply briefly."})],
            None,
            "",
            true,
            Some(1024),
        )
        .map_err(|_| ModelProbeError::Configuration("Could not prepare model check".into()))?;
        ThinkingProtocol::ResponsesReasoning.apply(&mut body, true, effort);
        let mut request = client.post(url).bearer_auth(api_key).json(&body);
        if let Some(headers) = headers {
            for (name, value) in headers {
                if let Some(value) = value.as_str() {
                    request = request.header(name, value);
                }
            }
        }
        let response = request.send().await.map_err(ModelProbeError::transport)?;
        if !response.status().is_success() {
            return Err(ModelProbeError::Http(response.status()));
        }
        let gateway_requested = headers.is_some_and(|headers| {
            headers.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case(MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER)
                    && value.as_str() == Some(MOI_MODEL_GATEWAY_ERROR_CONTRACT_V1)
            })
        });
        let direct_provider = !gateway_requested
            && !response
                .headers()
                .contains_key(MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER);
        let mut stream = response.bytes_stream();
        let mut frames = astra_core::sse_blocks::SseBlankLineUtf8Buf::new();
        let mut accumulator = astra_core::model_wire::responses::ResponseAccumulator::default();
        let mut size = 0usize;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(ModelProbeError::transport)?;
            let mut input = chunk.as_ref();
            while !input.is_empty() {
                let before = input.len();
                let block = frames
                    .next_frame(&mut input, Some(1024 * 1024))
                    .map_err(|error| match error {
                        astra_core::sse_blocks::SseFrameError::TooLarge { .. } => {
                            ModelProbeError::Response(
                                "Model check response exceeded its size limit",
                            )
                        }
                        _ => ModelProbeError::Response("Model check response has invalid encoding"),
                    })?;
                size = size.saturating_add(before - input.len());
                if size > 1024 * 1024 {
                    return Err(ModelProbeError::Response(
                        "Model check response exceeded its size limit",
                    ));
                }
                let Some(block) = block else { break };
                astra_core::model_wire::responses::observe_sse_block(&mut accumulator, &block)
                    .map_err(|failure| ModelProbeError::responses(failure, direct_provider))?;
                if accumulator.completed() {
                    return finish_response_probe(accumulator);
                }
            }
        }
        if let Some(tail) = frames
            .finish()
            .map_err(|_| ModelProbeError::Response("Model check response has invalid encoding"))?
        {
            astra_core::model_wire::responses::observe_sse_block(&mut accumulator, &tail)
                .map_err(|failure| ModelProbeError::responses(failure, direct_provider))?;
        }
        finish_response_probe(accumulator)
    })
    .await
    .map_err(|_| ModelProbeError::Timeout)?
}

fn finish_response_probe(
    accumulator: astra_core::model_wire::responses::ResponseAccumulator,
) -> Result<astra_core::model_wire::responses::ResponseOutput, ModelProbeError> {
    let output = accumulator.finish().map_err(|_| {
        ModelProbeError::Response("Model check did not produce a complete response")
    })?;
    // A typed output-limit terminal with generated tokens proves the model
    // was reached, even when all output was private reasoning. It does not
    // establish that a complete answer or thinking capability is available.
    let generated = !output.text.trim().is_empty()
        || (output.finish_reason.as_deref() == Some("length")
            && output
                .response_id
                .as_deref()
                .is_some_and(|id| !id.trim().is_empty())
            && output
                .usage
                .get("output_tokens")
                .and_then(Value::as_u64)
                .is_some_and(|count| count > 0));
    if !generated
        || !output.tool_calls.is_empty()
        || output.items.iter().any(|item| {
            item["type"] == "message"
                && item["content"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|part| part["type"] == "refusal"))
        })
    {
        return Err(ModelProbeError::Response(
            "Model check did not produce a complete response",
        ));
    }
    Ok(output)
}

async fn validate_connectivity_for_protocol(
    provider: &str,
    model_name: &str,
    api_key: &str,
    base_url: Option<&str>,
    probe_headers: Option<&Map<String, Value>>,
    probe_endpoint: Option<&str>,
    inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
) -> Result<(), ModelProbeError> {
    if provider == "mock" {
        return Ok(());
    }

    let timeout = connectivity_timeout(
        std::env::var("ASTRA_MODEL_CONNECTIVITY_TIMEOUT_SECONDS")
            .ok()
            .as_deref(),
    );
    // Connectivity probes reach external provider endpoints (Anthropic, Bedrock,
    // OpenAI-compatible base_urls) — same class of traffic as the LLM client.
    // Native providers share the LLM client's ambient proxy policy. User-owned
    // OpenAI-compatible endpoints instead use the pinned BYOK egress transport
    // below, matching their runtime path without delegating destination DNS.
    let make_client = async || {
        let result = if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER {
            crate::byok_endpoint::endpoint_client(base_url.unwrap_or_default())
                .await
                .map_err(|error| error.message)
        } else {
            astra_core::net::apply_env_proxy(reqwest::Client::builder().timeout(timeout))
                .build()
                .map(crate::byok_endpoint::EndpointClient::from)
                .map_err(|_| "Unable to create model HTTP client".to_string())
        };
        result.map_err(ModelProbeError::Network)
    };

    if inference_protocol == Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses) {
        let client = make_client().await?;
        let base = base_url
            .filter(|value| !value.trim().is_empty())
            .unwrap_or("https://api.openai.com/v1");
        let endpoint = probe_endpoint.unwrap_or("/responses");
        return probe_responses(
            timeout,
            &client,
            &astra_core::model_wire::endpoint_url(base, endpoint),
            model_name,
            api_key,
            probe_headers,
            None,
        )
        .await
        .map(|_| ());
    }

    let custom_messages = !matches!(provider, "anthropic" | "bedrock" | "typesafe")
        && probe_endpoint.is_some_and(|path| path.trim_matches('/') == "messages");
    let probe = async {
        let client = make_client().await?;
        let result = if provider == "typesafe" {
            if api_key.trim().is_empty() {
                return Err(ModelProbeError::Configuration(
                    "TypeSafe API key is not configured".into(),
                ));
            }
            let base = base_url
                .unwrap_or("https://api.typesafe.ai")
                .trim_end_matches('/')
                .trim_end_matches("/v1");
            let probe = format!("{base}/v1/systemone");
            let contract = typesafe_probe_contract();
            client
                .post(&probe)
                .bearer_auth(api_key)
                .json(&serde_json::json!({
                    "model": model_name, "state": contract.state, "questions": contract.questions
                }))
                .send()
                .await
        } else if provider == "anthropic" {
            let probe = anthropic_messages_probe_url(base_url);
            let mut req = client
                .post(&probe)
                .header("x-api-key", api_key)
                .header("anthropic-version", "2023-06-01")
                .header("content-type", "application/json");
            if let Some(headers) = probe_headers {
                for (k, v) in headers {
                    if let Some(s) = v.as_str() {
                        req = req.header(k, s);
                    }
                }
            }
            let mut body = serde_json::json!({
                "model": model_name,
                "messages": [{"role": "user", "content": "hi"}]
            });
            astra_core::model_wire::apply_chat_output_token_limit(&mut body, provider, 32);
            req.json(&body).send().await
        } else if provider == "bedrock" {
            let Some(base_url_value) = base_url.map(str::trim).filter(|url| !url.is_empty()) else {
                return Err(ModelProbeError::Configuration(
                    "No base_url for provider 'bedrock'. Set base_url to your Bedrock runtime root, e.g. https://bedrock-runtime.us-east-1.amazonaws.com."
                        .to_string(),
                ));
            };
            let Ok(probe) = bedrock_converse_probe_url(base_url_value, model_name) else {
                return Err(ModelProbeError::Configuration(
                    "Invalid base_url for provider 'bedrock'. Set it to your Bedrock runtime root."
                        .into(),
                ));
            };
            let mut req = client
                .post(&probe)
                .header("authorization", format!("Bearer {}", api_key))
                .header("content-type", "application/json");
            if let Some(headers) = probe_headers {
                for (k, v) in headers {
                    if let Some(s) = v.as_str() {
                        req = req.header(k, s);
                    }
                }
            }
            req.json(&serde_json::json!({
                "messages": [{
                    "role": "user",
                    "content": [{"text": "hi"}]
                }],
                "inferenceConfig": {
                    "maxTokens": 32
                }
            }))
            .send()
            .await
        } else {
            let base_trim = base_url.map(str::trim).filter(|s| !s.is_empty());
            let url = match base_trim {
                Some(b) => b.trim_end_matches('/').to_string(),
                None if provider == "openai" => "https://api.openai.com/v1".to_string(),
                // Deliberately refuse to guess for unknown providers with no base_url —
                // the admin must specify base_url for any non-OpenAI provider.
                // This aligns with the runtime's guarantee that base_url is always set
                // from the DB row before calling llm_completions_url_for_provider.
                None => {
                    return Err(ModelProbeError::Configuration(format!(
                        "No base_url for provider '{provider}'. \
                             Set base_url (e.g. DashScope/Moonshot compatible-mode /v1 root).",
                    )));
                }
            };
            let endpoint = probe_endpoint.unwrap_or("/chat/completions");
            let probe = astra_core::model_wire::endpoint_url(&url, endpoint);
            let mut req = client
                .post(&probe)
                .header("authorization", format!("Bearer {}", api_key))
                .header("content-type", "application/json");
            if let Some(headers) = probe_headers {
                for (k, v) in headers {
                    if let Some(s) = v.as_str() {
                        req = req.header(k, s);
                    }
                }
            }
            let mut body = serde_json::json!({
                "model": model_name,
                "messages": [{"role": "user", "content": "hi"}]
            });
            astra_core::model_wire::apply_chat_output_token_limit(
                &mut body,
                if custom_messages {
                    "anthropic"
                } else {
                    provider
                },
                32,
            );
            if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER {
                req = req.timeout(Duration::from_secs(360));
            }
            req.json(&body).send().await
        };

        match result {
            Ok(resp) if resp.status().is_success() => {
                validate_probe_response(resp, provider, custom_messages).await
            }
            Ok(resp) => Err(ModelProbeError::Http(resp.status())),
            Err(error) => Err(ModelProbeError::transport(error)),
        }
    };
    let timeout = if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER {
        Duration::from_secs(360)
    } else {
        timeout
    };
    tokio::time::timeout(timeout, probe)
        .await
        .map_err(|_| ModelProbeError::Timeout)?
}

async fn validate_probe_response(
    mut response: reqwest::Response,
    provider: &str,
    custom_messages: bool,
) -> Result<(), ModelProbeError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(ModelProbeError::transport)? {
        if bytes.len().saturating_add(chunk.len()) > 1024 * 1024 {
            return Err(ModelProbeError::Response(
                "Model check response exceeded its size limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    let value: Value = if provider == "typesafe" {
        astra_turn_types::parse_unique_json(&bytes)
    } else {
        serde_json::from_slice(&bytes)
    }
    .map_err(|_| ModelProbeError::Response("Model check returned an invalid provider response"))?;
    if !valid_probe_response(provider, &value)
        && !(custom_messages && valid_probe_response("anthropic", &value))
    {
        return Err(ModelProbeError::Response(
            "Model check returned an invalid provider response",
        ));
    }
    Ok(())
}

fn valid_probe_response(provider: &str, value: &Value) -> bool {
    if !value.is_object() || value.get("error").is_some_and(|error| !error.is_null()) {
        return false;
    }
    let text = |value: &Value| value.as_str().is_some_and(|text| !text.trim().is_empty());
    match provider {
        "anthropic" => value["content"].as_array().is_some_and(|parts| {
            parts
                .iter()
                .all(|part| part["type"] != "tool_use" && part["type"] != "refusal")
                && parts.iter().any(|part| {
                    (part["type"] == "text" && text(&part["text"]))
                        || (value["stop_reason"] == "max_tokens"
                            && part["type"] == "thinking"
                            && text(&part["thinking"]))
                })
        }),
        "bedrock" => value["output"]["message"]["content"]
            .as_array()
            .is_some_and(|parts| {
                parts.iter().all(|part| part.get("toolUse").is_none())
                    && parts.iter().any(|part| {
                        text(&part["text"])
                            || (value["stopReason"] == "max_tokens"
                                && text(&part["reasoningContent"]["reasoningText"]["text"]))
                    })
            }),
        "typesafe" => value["model"].as_str().is_some_and(|model| {
            let native = serde_json::json!({
                "schema_version": astra_turn_types::JUDGMENT_SCHEMA_VERSION,
                "model": model,
                "answers": value["answers"],
            });
            astra_turn_types::normalize_judgment_response(
                &typesafe_probe_contract(),
                &native.to_string(),
                model,
                Some(astra_turn_types::JudgmentResponseProvenance::ProviderProbability),
            )
            .is_ok()
        }),
        _ => value["choices"]
            .as_array()
            .and_then(|choices| choices.first())
            .is_some_and(|choice| {
                let message = &choice["message"];
                let finish = &choice["finish_reason"];
                (finish.is_null() || matches!(finish.as_str(), Some("stop" | "length")))
                    && message.is_object()
                    && message
                        .get("role")
                        .is_none_or(|role| role.is_null() || role == "assistant")
                    && message
                        .get("content")
                        .is_none_or(|content| content.is_null() || content.is_string())
                    && message.get("refusal").is_none_or(Value::is_null)
                    && message.get("tool_calls").is_none_or(|calls| {
                        calls.is_null() || calls.as_array().is_some_and(Vec::is_empty)
                    })
                    && (text(&message["content"])
                        || (choice["finish_reason"] == "length"
                            && (text(&message["reasoning_content"])
                                || (value["choices"]
                                    .as_array()
                                    .is_some_and(|choices| choices.len() == 1)
                                    && has_reasoning_tokens(value)))))
            }),
    }
}

fn has_reasoning_tokens(value: &Value) -> bool {
    [
        "/usage/completion_tokens_details/reasoning_tokens",
        "/usage/reasoning_tokens",
    ]
    .iter()
    .any(|path| {
        value
            .pointer(path)
            .and_then(Value::as_u64)
            .is_some_and(|tokens| tokens > 0)
    })
}

fn typesafe_probe_contract() -> astra_turn_types::JudgmentRequest {
    use astra_turn_types::{JUDGMENT_SCHEMA_VERSION, JudgmentQuestion, JudgmentRequest};
    JudgmentRequest {
        schema_version: JUDGMENT_SCHEMA_VERSION,
        state: serde_json::json!("Astra connectivity probe"),
        questions: [(
            "connected".into(),
            JudgmentQuestion::Noul {
                instructions: "Does the state mention Astra?".into(),
                criteria: None,
            },
        )]
        .into(),
    }
}

#[cfg(test)]
fn is_deepseek_probe_route(provider: &str, base_url: &str) -> bool {
    canonical_thinking_protocol(provider, base_url, "") == ThinkingProtocol::ThinkingObject
}

/// Explicit protocol-aware check; unknown OpenAI-compatible routes are never
/// probed with guessed extension fields. Probe failure leaves capability unknown.
pub async fn probe_thinking_behavior(
    provider: &str,
    model_name: &str,
    api_key: &str,
    base_url: Option<&str>,
) -> ThinkingProbeResult {
    probe_thinking_behavior_with_protocol(provider, model_name, api_key, base_url, None, None, None)
        .await
}

async fn probe_thinking_behavior_with_protocol(
    provider: &str,
    model_name: &str,
    api_key: &str,
    base_url: Option<&str>,
    probe_headers: Option<&Map<String, Value>>,
    probe_effort: Option<&str>,
    protocol_override: Option<ThinkingProtocol>,
) -> ThinkingProbeResult {
    tokio::time::timeout(
        Duration::from_secs(30),
        probe_thinking_behavior_with_protocol_inner(
            provider,
            model_name,
            api_key,
            base_url,
            probe_headers,
            probe_effort,
            protocol_override,
        ),
    )
    .await
    .unwrap_or_else(|_| ThinkingProbeResult {
        capability: ThinkingCapability::None,
        error: Some("Thinking probe total budget exhausted".into()),
    })
}

async fn probe_thinking_behavior_with_protocol_inner(
    provider: &str,
    model_name: &str,
    api_key: &str,
    base_url: Option<&str>,
    probe_headers: Option<&Map<String, Value>>,
    probe_effort: Option<&str>,
    protocol_override: Option<ThinkingProtocol>,
) -> ThinkingProbeResult {
    if provider == "mock" || provider == "typesafe" {
        return ThinkingProbeResult {
            capability: ThinkingCapability::None,
            error: None,
        };
    }

    let client_result = if provider == crate::byok_endpoint::COMPATIBLE_PROVIDER {
        crate::byok_endpoint::endpoint_client(base_url.unwrap_or_default())
            .await
            .map_err(|error| error.message)
    } else {
        astra_core::net::apply_env_proxy(
            reqwest::Client::builder().timeout(std::time::Duration::from_secs(15)),
        )
        .build()
        .map(crate::byok_endpoint::EndpointClient::from)
        .map_err(|e| e.to_string())
    };
    let client = match client_result {
        Ok(c) => c,
        Err(e) => {
            return ThinkingProbeResult {
                capability: ThinkingCapability::None,
                error: Some(format!("Client error: {e}")),
            };
        }
    };

    if provider == "bedrock" {
        return probe_bedrock(&client, model_name, api_key, base_url).await;
    }
    if provider == "anthropic" {
        return probe_anthropic(&client, model_name, api_key, base_url).await;
    }

    let url = base_url
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(if provider == "openai" {
            "https://api.openai.com/v1"
        } else {
            ""
        });
    if url.is_empty() {
        return ThinkingProbeResult {
            capability: ThinkingCapability::None,
            error: Some("No base_url configured".into()),
        };
    }
    let protocol =
        protocol_override.unwrap_or_else(|| canonical_thinking_protocol(provider, url, model_name));
    if protocol == ThinkingProtocol::ResponsesReasoning {
        return match probe_responses(
            DEFAULT_PROBE_TIMEOUT,
            &client,
            &astra_core::model_wire::responses::endpoint_url(url),
            model_name,
            api_key,
            probe_headers,
            Some(probe_effort.unwrap_or("high")),
        )
        .await
        {
            Ok(output)
                if output.finish_reason.as_deref() != Some("length")
                    && output.items.iter().any(|item| item["type"] == "reasoning") =>
            {
                ThinkingProbeResult {
                    capability: ThinkingCapability::EffortOnly,
                    error: None,
                }
            }
            Ok(_) => ThinkingProbeResult {
                capability: ThinkingCapability::None,
                error: Some(
                    "No observable reasoning in enabled mode; capability remains unknown".into(),
                ),
            },
            Err(error) => ThinkingProbeResult {
                capability: ThinkingCapability::None,
                error: Some(error.to_string()),
            },
        };
    }
    probe_chat_protocol(
        &client,
        provider,
        model_name,
        &astra_core::model_wire::endpoint_url(url, "chat/completions"),
        api_key,
        protocol,
    )
    .await
}

/// First 300 bytes of a provider error body, cut on a UTF-8 character boundary
/// so non-ASCII (for example Chinese) provider messages cannot panic the probe.
fn thinking_probe_error_detail(text: &str) -> &str {
    const MAX_DETAIL_BYTES: usize = 300;
    let mut end = text.len().min(MAX_DETAIL_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

async fn probe_bedrock(
    client: &reqwest::Client,
    model_name: &str,
    api_key: &str,
    base_url: Option<&str>,
) -> ThinkingProbeResult {
    let Some(base) = base_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return ThinkingProbeResult {
            capability: ThinkingCapability::None,
            error: Some("No base_url for bedrock".into()),
        };
    };
    let Ok(probe_url) = bedrock_converse_probe_url(base, model_name) else {
        return ThinkingProbeResult {
            capability: ThinkingCapability::None,
            error: Some("Invalid base_url for bedrock".into()),
        };
    };

    // Bedrock: try with thinking enabled.
    // maxTokens MUST be > budget_tokens — Bedrock rejects otherwise.
    let body = serde_json::json!({
        "messages": [{"role": "user", "content": [{"text": "Say hello"}]}],
        "inferenceConfig": {"maxTokens": 2048},
        "additionalModelRequestFields": {
            "thinking": {"type": "enabled", "budget_tokens": 1024}
        }
    });
    let resp = client
        .post(&probe_url)
        .header("authorization", format!("Bearer {api_key}"))
        .header("content-type", "application/json")
        .json(&body)
        .send()
        .await;

    match resp {
        Ok(r) if r.status().as_u16() < 400 => ThinkingProbeResult {
            capability: ThinkingCapability::Both,
            error: None,
        },
        Ok(r) => {
            let status = r.status().as_u16();
            let text = r.text().await.unwrap_or_default();
            let detail = thinking_probe_error_detail(&text);
            if status == 400 && text.contains("think") {
                // 400 mentioning "thinking" = model rejects the thinking param
                ThinkingProbeResult {
                    capability: ThinkingCapability::None,
                    error: None,
                }
            } else if status == 400 {
                // 400 for other reasons (format issue?) — log but assume Both
                // since Sonnet/Opus are known to support thinking even if the
                // probe format was slightly wrong.
                ThinkingProbeResult {
                    capability: ThinkingCapability::Both,
                    error: Some(format!("Bedrock probe 400 (assuming Both): {detail}")),
                }
            } else {
                ThinkingProbeResult {
                    capability: ThinkingCapability::None,
                    error: Some(format!("Bedrock probe HTTP {status}: {detail}")),
                }
            }
        }
        Err(e) => ThinkingProbeResult {
            capability: ThinkingCapability::None,
            error: Some(format!("Bedrock probe failed: {e}")),
        },
    }
}

async fn probe_anthropic(
    client: &reqwest::Client,
    model_name: &str,
    api_key: &str,
    base_url: Option<&str>,
) -> ThinkingProbeResult {
    let probe_url = anthropic_messages_probe_url(base_url);

    // Anthropic: try with thinking enabled.
    // max_tokens MUST be > budget_tokens.
    let body = serde_json::json!({
        "model": model_name,
        "max_tokens": 2048,
        "messages": [{"role": "user", "content": "Say hello"}],
        "thinking": {"type": "enabled", "budget_tokens": 1024}
    });
    let resp = client
        .post(&probe_url)
        .header("x-api-key", api_key)
        .header("anthropic-version", "2023-06-01")
        .header("content-type", "application/json")
        .json(&body)
        .send()
        .await;

    match resp {
        Ok(r) if r.status().as_u16() < 400 => ThinkingProbeResult {
            capability: ThinkingCapability::Both,
            error: None,
        },
        Ok(r) => {
            let status = r.status().as_u16();
            let text = r.text().await.unwrap_or_default();
            let detail = thinking_probe_error_detail(&text);
            if status == 400 && text.contains("think") {
                ThinkingProbeResult {
                    capability: ThinkingCapability::None,
                    error: None,
                }
            } else if status == 400 {
                ThinkingProbeResult {
                    capability: ThinkingCapability::Both,
                    error: Some(format!("Anthropic probe 400 (assuming Both): {detail}")),
                }
            } else {
                ThinkingProbeResult {
                    capability: ThinkingCapability::None,
                    error: Some(format!("Anthropic probe HTTP {status}: {detail}")),
                }
            }
        }
        Err(e) => ThinkingProbeResult {
            capability: ThinkingCapability::None,
            error: Some(format!("Anthropic probe failed: {e}")),
        },
    }
}

async fn send_openai_probe(
    client: &reqwest::Client,
    url: &str,
    api_key: &str,
    body: &serde_json::Value,
    observe_usage_reasoning: bool,
) -> Result<bool, String> {
    send_openai_probe_with_timeout(
        client,
        url,
        api_key,
        body,
        observe_usage_reasoning,
        Duration::from_secs(15),
    )
    .await
}

async fn send_openai_probe_with_timeout(
    client: &reqwest::Client,
    url: &str,
    api_key: &str,
    body: &serde_json::Value,
    observe_usage_reasoning: bool,
    request_timeout: Duration,
) -> Result<bool, String> {
    let mut resp = client
        .post(url)
        .header("authorization", format!("Bearer {api_key}"))
        .header("content-type", "application/json")
        .timeout(request_timeout)
        .json(body)
        .send()
        .await
        .map_err(thinking_probe::transport_error)?;

    if resp.status().as_u16() >= 400 {
        let status = resp.status().as_u16();
        return Err(format!("Thinking probe HTTP {status}"));
    }

    // Bound both buffered JSON and SSE responses, including malicious gateways.
    let mut bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(thinking_probe::transport_error)?
    {
        if bytes.len().saturating_add(chunk.len()) > 1024 * 1024 {
            return Err("Thinking probe response exceeded size limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    let json = thinking_probe::parse_response(&bytes, body["stream"] == true)?;
    thinking_probe::validate_output(&json)?;

    let content = json
        .get("choices")
        .and_then(|c| c.get(0))
        .and_then(|c| c.get("message"))
        .and_then(|m| m.get("content"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");

    let has_think_tags = content
        .split_once("<think>")
        .and_then(|(_, rest)| rest.split_once("</think>"))
        .is_some_and(|(reasoning, _)| !reasoning.trim().is_empty());
    let has_reasoning_content = json
        .get("choices")
        .and_then(|c| c.get(0))
        .and_then(|c| c.get("message"))
        .and_then(|m| m.get("reasoning_content"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| !s.is_empty());

    let usage_reasoning = observe_usage_reasoning && has_reasoning_tokens(&json);
    let observed = has_think_tags || has_reasoning_content || usage_reasoning;
    if !observed
        && json
            .pointer("/choices/0/finish_reason")
            .and_then(Value::as_str)
            == Some("length")
    {
        return Err("Truncated thinking probe cannot establish absence of reasoning".into());
    }
    Ok(observed)
}

// ── Noop implementation ──────────────────────────────────────────────────────

pub struct UnconfiguredModelService;

#[async_trait]
impl ModelService for UnconfiguredModelService {
    async fn create_model(
        &self,
        _: String,
        _: ModelCreateRequestData,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("model service not configured"))
    }
    async fn list_models(
        &self,
        _: String,
        _: bool,
    ) -> Result<Vec<ModelListItem>, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("model service not configured"))
    }
    async fn get_model(&self, _: String) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("model service not configured"))
    }
    async fn resolve_model_offering(
        &self,
        _: String,
    ) -> Result<ResolvedModelOffering, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("model service not configured"))
    }
    async fn update_model(
        &self,
        _: String,
        _: ModelUpdateRequestData,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("model service not configured"))
    }
    async fn delete_model(&self, _: String) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("model service not configured"))
    }
    async fn check_model(
        &self,
        _: String,
    ) -> Result<ModelRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("model service not configured"))
    }
}

// ── HTTP types ───────────────────────────────────────────────────────────────

fn default_user_model_context_window() -> i32 {
    128_000
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserModelCreateRequest {
    pub connection_id: Option<String>,
    pub name: String,
    pub provider: String,
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    pub model: String,
    pub base_url: Option<String>,
    #[serde(default)]
    pub api_key: String,
    #[serde(default = "default_user_model_context_window")]
    pub context_window: i32,
    #[serde(default)]
    pub is_default: bool,
}

impl std::fmt::Debug for UserModelCreateRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserModelCreateRequest")
            .field("name", &self.name)
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("api_key", &"<redacted>")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserModelUpdateRequest {
    pub api_key: Option<String>,
    pub inference_protocol: Option<astra_core::model_wire::LlmProviderProtocol>,
    pub responses_reasoning_history: Option<astra_core::model_wire::responses::ReasoningHistory>,
    pub context_window: Option<i32>,
    pub is_default: Option<bool>,
    pub is_active: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserModelListResponse {
    pub items: Vec<UserModelRecord>,
}

#[derive(Deserialize)]
pub struct ModelCreateRequest {
    pub name: String,
    pub provider: String,
    pub api_key: String,
    pub base_url: Option<String>,
    pub description: Option<String>,
    pub context_window: Option<i32>,
    pub max_completion_tokens: Option<i32>,
    #[serde(default = "default_text_vec")]
    pub input_modalities: Vec<String>,
    #[serde(default = "default_text_vec")]
    pub output_modalities: Vec<String>,
    #[serde(default)]
    pub supported_parameters: Vec<String>,
    pub pricing: Option<ConfiguredPricingData>,
    pub architecture: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub quirks: Option<QuirksData>,
}

fn default_text_vec() -> Vec<String> {
    vec!["text".to_string()]
}

#[derive(Deserialize)]
pub struct ModelUpdateRequest {
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    pub provider: Option<String>,
    pub description: Option<String>,
    pub context_window: Option<i32>,
    pub max_completion_tokens: Option<i32>,
    pub input_modalities: Option<Vec<String>>,
    pub output_modalities: Option<Vec<String>>,
    pub supported_parameters: Option<Vec<String>>,
    pub pricing: Option<ConfiguredPricingData>,
    pub architecture: Option<String>,
    pub tags: Option<Vec<String>>,
    pub is_active: Option<bool>,
    pub quirks: Option<QuirksData>,
}

#[derive(Serialize, PartialEq)]
pub struct ModelResponse {
    pub model_id: String,
    pub name: String,
    pub provider: String,
    pub base_url: Option<String>,
    pub description: Option<String>,
    pub is_active: bool,
    pub context_window: i32,
    pub max_completion_tokens: Option<i32>,
    pub input_modalities: Vec<String>,
    pub output_modalities: Vec<String>,
    pub supported_parameters: Vec<String>,
    pub pricing: PricingData,
    pub architecture: Option<String>,
    pub tags: Vec<String>,
    pub quirks: QuirksData,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connectivity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_capability: Option<ThinkingCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_probe: Option<ThinkingProbeResult>,
}

// This public observation may acquire optional metadata. Execution requests,
// admission decisions, and their enum values retain their strict contracts.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ModelListItemResponse {
    /// Optional additive catalog metadata; older servers omit it.
    #[serde(default)]
    pub supports_image_input: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supported_reasoning_efforts: Option<Vec<String>>,
    pub thinking_protocol: Option<ThinkingProtocol>,
    pub offering_id: String,
    pub access_id: String,
    pub access_kind: ModelAccessKind,
    pub access_label: String,
    pub execution_placement: ModelExecutionPlacement,
    pub name: String,
    pub provider: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub context_window: i32,
    pub max_completion_tokens: Option<i32>,
    pub architecture: Option<String>,
    pub thinking_capability: Option<ThinkingCapability>,
    pub pricing: Option<ModelCatalogPricing>,
}

impl ModelListItemResponse {
    /// Older Genesis pickers cannot retain the model default with an exact inventory.
    pub fn omit_genesis_picker_controls(&mut self) {
        if self.access_kind == ModelAccessKind::AstraCloud && self.access_id == "genesis" {
            self.thinking_capability = None;
            self.thinking_protocol = None;
            self.supported_reasoning_efforts = None;
        }
    }
}

impl From<ModelRecord> for ModelResponse {
    fn from(r: ModelRecord) -> Self {
        Self {
            model_id: r.model_id,
            name: r.name,
            provider: r.provider,
            base_url: r.base_url,
            description: r.description,
            is_active: r.is_active,
            context_window: r.context_window,
            max_completion_tokens: r.max_completion_tokens,
            input_modalities: r.input_modalities,
            output_modalities: r.output_modalities,
            supported_parameters: r.supported_parameters,
            pricing: r.pricing,
            architecture: r.architecture,
            tags: r.tags,
            quirks: r.quirks,
            connectivity: r.connectivity,
            thinking_capability: r.thinking_capability,
            thinking_probe: r.thinking_probe,
        }
    }
}

impl From<ModelListItem> for ModelListItemResponse {
    fn from(r: ModelListItem) -> Self {
        Self {
            supports_image_input: r.supports_image_input,
            supported_reasoning_efforts: r.supported_reasoning_efforts,
            thinking_protocol: r.thinking_protocol,
            offering_id: r.offering_id,
            access_id: r.access_id,
            access_kind: r.access_kind,
            access_label: r.access_label,
            execution_placement: r.execution_placement,
            name: r.name,
            provider: r.provider,
            description: r.description,
            is_active: r.is_active,
            context_window: r.context_window,
            max_completion_tokens: r.max_completion_tokens,
            architecture: r.architecture,
            thinking_capability: r.thinking_capability,
            pricing: r.pricing,
        }
    }
}

impl From<ModelListItemResponse> for ModelListItem {
    fn from(item: ModelListItemResponse) -> Self {
        Self {
            supports_image_input: item.supports_image_input,
            supported_reasoning_efforts: item.supported_reasoning_efforts,
            thinking_protocol: item.thinking_protocol,
            offering_id: item.offering_id,
            access_id: item.access_id,
            access_kind: item.access_kind,
            access_label: item.access_label,
            execution_placement: item.execution_placement,
            name: item.name,
            provider: item.provider,
            description: item.description,
            is_active: item.is_active,
            context_window: item.context_window,
            max_completion_tokens: item.max_completion_tokens,
            architecture: item.architecture,
            thinking_capability: item.thinking_capability,
            pricing: item.pricing,
        }
    }
}

/// Whether the frozen published 0.2.12 catalog format (version 2) can name
/// this thinking protocol. Its strict decoder covers exactly the protocols
/// published with 0.2.12; a newer protocol must not be disguised as one of
/// them.
fn thinking_protocol_is_catalog_v2_representable(protocol: ThinkingProtocol) -> bool {
    matches!(
        protocol,
        ThinkingProtocol::Unknown
            | ThinkingProtocol::EnableThinking
            | ThinkingProtocol::ThinkingObject
            | ThinkingProtocol::ReasoningEffort
            | ThinkingProtocol::Moonshot
    )
}

/// Frozen published 0.2.12 (catalog format version 2) projection of one
/// catalog Offering. It carries exactly the published field set; additive
/// metadata such as `supported_reasoning_efforts` is negotiated through
/// newer explicit formats instead.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModelListItemResponseV2 {
    pub thinking_protocol: Option<ThinkingProtocol>,
    pub offering_id: String,
    pub access_id: String,
    pub access_kind: ModelAccessKind,
    pub access_label: String,
    pub execution_placement: ModelExecutionPlacement,
    pub name: String,
    pub provider: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub context_window: i32,
    pub max_completion_tokens: Option<i32>,
    pub architecture: Option<String>,
    pub thinking_capability: Option<ThinkingCapability>,
    pub pricing: Option<ModelCatalogPricing>,
}

impl From<ModelListItemResponse> for ModelListItemResponseV2 {
    fn from(mut item: ModelListItemResponse) -> Self {
        item.omit_genesis_picker_controls();
        // An Offering whose protocol the frozen enum cannot name stays
        // listed, but its thinking controls are conservatively hidden:
        // `null` means unknown/unexpressed here, never a differently meaning
        // published protocol. Full thinking options for such Offerings
        // require an explicitly negotiated newer catalog format.
        let representable = item
            .thinking_protocol
            .is_none_or(thinking_protocol_is_catalog_v2_representable);
        Self {
            thinking_protocol: if representable {
                item.thinking_protocol
            } else {
                None
            },
            offering_id: item.offering_id,
            access_id: item.access_id,
            access_kind: item.access_kind,
            access_label: item.access_label,
            execution_placement: item.execution_placement,
            name: item.name,
            provider: item.provider,
            description: item.description,
            is_active: item.is_active,
            context_window: item.context_window,
            max_completion_tokens: item.max_completion_tokens,
            architecture: item.architecture,
            thinking_capability: if representable {
                item.thinking_capability
            } else {
                None
            },
            pricing: item.pricing,
        }
    }
}

/// Frozen published 0.2.12 (catalog format version 2) page envelope: the
/// same seek pagination and revision, with items already projected.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelListPageResponseV2 {
    pub items: Vec<ModelListItemResponseV2>,
    pub next_cursor: Option<ModelListCursor>,
    pub limit: u32,
    pub total: u32,
    pub catalog_revision: String,
}

impl From<ModelListPageResponse> for ModelListPageResponseV2 {
    fn from(page: ModelListPageResponse) -> Self {
        Self {
            items: page.items.into_iter().map(Into::into).collect(),
            next_cursor: page.next_cursor,
            limit: page.limit,
            total: page.total,
            catalog_revision: page.catalog_revision,
        }
    }
}

/// Frozen published 0.2.12 (catalog format version 2) Model Access
/// projection.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ModelAccessProjectionResponseV2 {
    pub accesses: Vec<ModelAccessViewResponse>,
    pub offerings: Vec<ModelListItemResponseV2>,
    pub default_offering_id: Option<String>,
    /// The Astra-owned result of resolving a default against this effective
    /// catalog.  Clients must not infer a replacement default when this is
    /// `invalid`; the listed Offerings remain available for an explicit user
    /// choice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_resolution: Option<ModelDefaultResolution>,
    pub next_cursor: Option<ModelListCursor>,
    /// Requested page size after server-side clamping.
    pub limit: u32,
    /// Number of effective Offerings in the complete catalog, not this page.
    pub total: u32,
    pub catalog_revision: String,
    pub observed_at: String,
}

impl From<ModelAccessProjectionResponse> for ModelAccessProjectionResponseV2 {
    fn from(projection: ModelAccessProjectionResponse) -> Self {
        Self {
            accesses: projection.accesses,
            offerings: projection.offerings.into_iter().map(Into::into).collect(),
            default_offering_id: projection.default_offering_id,
            default_resolution: projection.default_resolution,
            next_cursor: projection.next_cursor,
            limit: projection.limit,
            total: projection.total,
            catalog_revision: projection.catalog_revision,
            observed_at: projection.observed_at,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeclaredModelAccess {
    pub id: String,
    pub kind: ModelAccessKind,
    pub label: String,
    pub execution_placement: ModelExecutionPlacement,
    pub availability: ModelAccessAvailability,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelAccessStatus {
    SettingUp,
    Ready,
    Degraded,
    ActionRequired,
    Unavailable,
    Disabled,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelAccessReason {
    Provisioning,
    NoEligibleOfferings,
    ReauthenticationRequired,
    BillingActionRequired,
    ConnectionDegraded,
    ConnectionUnavailable,
    DeviceOffline,
    PolicyDisabled,
}

/// Source-owned availability facts used to build the user-facing projection.
///
/// Effective Offerings remain a separate fact: `Ready` without any eligible
/// Offering projects to `ActionRequired`, while non-usable states must not
/// expose an Offering that clients could select.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ModelAccessAvailability {
    Ready,
    SettingUp {
        reason: ModelAccessReason,
    },
    Degraded {
        reason: ModelAccessReason,
        usable: bool,
        retry_after_seconds: Option<u32>,
    },
    ActionRequired {
        reason: ModelAccessReason,
    },
    Unavailable {
        reason: ModelAccessReason,
        retry_after_seconds: Option<u32>,
    },
    Disabled {
        reason: ModelAccessReason,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelAccessAction {
    ContactAdministrator,
    ReconnectDevice,
    ConfigureDeviceModels,
    ConfigureCloudByokModels,
    Reauthenticate,
    ManageBilling,
    Retry,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ModelAccessViewResponse {
    pub id: String,
    pub kind: ModelAccessKind,
    pub label: String,
    pub execution_placement: ModelExecutionPlacement,
    pub status: ModelAccessStatus,
    pub reason: Option<ModelAccessReason>,
    pub usable: bool,
    pub retry_after_seconds: Option<u32>,
    pub available_model_count: u32,
    pub actions: Vec<ModelAccessAction>,
}

// Like ModelListPageResponse, this is a read-only catalog projection.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ModelAccessProjectionResponse {
    pub accesses: Vec<ModelAccessViewResponse>,
    pub offerings: Vec<ModelListItemResponse>,
    pub default_offering_id: Option<String>,
    /// The Astra-owned result of resolving a default against this effective
    /// catalog.  Clients must not infer a replacement default when this is
    /// `invalid`; the listed Offerings remain available for an explicit user
    /// choice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_resolution: Option<ModelDefaultResolution>,
    pub next_cursor: Option<ModelListCursor>,
    /// Requested page size after server-side clamping.
    pub limit: u32,
    /// Number of effective Offerings in the complete catalog, not this page.
    pub total: u32,
    pub catalog_revision: String,
    pub observed_at: String,
}

/// The authority that nominated a candidate default.  Astra owns resolution;
/// an external provider may only nominate a candidate for its own scoped
/// catalog.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelDefaultSource {
    Astra,
    ExternalProvider,
}

/// The catalog boundary against which a default candidate is valid.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelDefaultScope {
    EffectiveCatalog,
}

/// A scoped, source-owned proposal.  This deliberately is not a bare model
/// id: future workspace and platform policies can add candidates without
/// letting a provider redefine Astra's precedence rules.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ModelDefaultCandidate {
    pub offering_id: String,
    pub source: ModelDefaultSource,
    pub scope: ModelDefaultScope,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelDefaultInvalidReason {
    InvalidOfferingId,
    NotEffectiveOffering,
}

/// Outcome of resolving the default separately from projecting the usable
/// catalog.  `Invalid` is an upstream contract violation, but it must not
/// hide otherwise authorized Offerings from a user selecting one manually.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ModelDefaultResolution {
    Selected {
        offering_id: String,
        source: ModelDefaultSource,
        scope: ModelDefaultScope,
    },
    Missing,
    Invalid {
        reason: ModelDefaultInvalidReason,
    },
}

struct ProjectedModelAccessAvailability {
    status: ModelAccessStatus,
    reason: Option<ModelAccessReason>,
    usable: bool,
    retry_after_seconds: Option<u32>,
    actions: Vec<ModelAccessAction>,
}

fn model_access_projection_conflict(
    access: &DeclaredModelAccess,
    detail: &str,
) -> crate::service_error::ServiceError {
    crate::service_error::ServiceError::conflict(format!(
        "Model Access '{}' has inconsistent availability: {detail}",
        access.id
    ))
}

fn validate_retry_after(
    access: &DeclaredModelAccess,
    retry_after_seconds: Option<u32>,
) -> crate::service_error::ServiceResult<()> {
    if retry_after_seconds == Some(0) {
        return Err(model_access_projection_conflict(
            access,
            "retry_after_seconds must be positive when present",
        ));
    }
    Ok(())
}

fn recovery_actions(
    kind: ModelAccessKind,
    status: ModelAccessStatus,
    reason: Option<ModelAccessReason>,
) -> Vec<ModelAccessAction> {
    match (status, reason, kind) {
        (ModelAccessStatus::Ready | ModelAccessStatus::SettingUp, _, _) => Vec::new(),
        (_, Some(ModelAccessReason::ReauthenticationRequired), _) => {
            vec![ModelAccessAction::Reauthenticate]
        }
        (_, Some(ModelAccessReason::BillingActionRequired), _) => {
            vec![ModelAccessAction::ManageBilling]
        }
        (_, Some(ModelAccessReason::DeviceOffline), _) => {
            vec![ModelAccessAction::ReconnectDevice]
        }
        (_, Some(ModelAccessReason::NoEligibleOfferings), ModelAccessKind::ThisDevice) => {
            vec![ModelAccessAction::ConfigureDeviceModels]
        }
        (_, Some(ModelAccessReason::NoEligibleOfferings), ModelAccessKind::CloudByok) => {
            vec![ModelAccessAction::ConfigureCloudByokModels]
        }
        (
            _,
            Some(ModelAccessReason::NoEligibleOfferings | ModelAccessReason::PolicyDisabled),
            _,
        ) => {
            vec![ModelAccessAction::ContactAdministrator]
        }
        (
            ModelAccessStatus::Degraded | ModelAccessStatus::Unavailable,
            Some(ModelAccessReason::ConnectionDegraded | ModelAccessReason::ConnectionUnavailable),
            _,
        ) => vec![ModelAccessAction::Retry],
        _ => Vec::new(),
    }
}

fn project_access_availability(
    access: &DeclaredModelAccess,
    available_model_count: u32,
) -> crate::service_error::ServiceResult<ProjectedModelAccessAvailability> {
    let has_offerings = available_model_count > 0;
    let (status, reason, usable, retry_after_seconds) = match &access.availability {
        ModelAccessAvailability::Ready if has_offerings => {
            (ModelAccessStatus::Ready, None, true, None)
        }
        ModelAccessAvailability::Ready => (
            ModelAccessStatus::ActionRequired,
            Some(ModelAccessReason::NoEligibleOfferings),
            false,
            None,
        ),
        ModelAccessAvailability::SettingUp { reason } => {
            if *reason != ModelAccessReason::Provisioning || has_offerings {
                return Err(model_access_projection_conflict(
                    access,
                    "setting_up requires provisioning with no effective Offerings",
                ));
            }
            (ModelAccessStatus::SettingUp, Some(*reason), false, None)
        }
        ModelAccessAvailability::Degraded {
            reason,
            usable,
            retry_after_seconds,
        } => {
            if *reason != ModelAccessReason::ConnectionDegraded || *usable != has_offerings {
                return Err(model_access_projection_conflict(
                    access,
                    "degraded requires a connection_degraded reason and usable must match effective Offering availability",
                ));
            }
            validate_retry_after(access, *retry_after_seconds)?;
            (
                ModelAccessStatus::Degraded,
                Some(*reason),
                *usable,
                *retry_after_seconds,
            )
        }
        ModelAccessAvailability::ActionRequired { reason } => {
            if has_offerings
                || !matches!(
                    reason,
                    ModelAccessReason::NoEligibleOfferings
                        | ModelAccessReason::ReauthenticationRequired
                        | ModelAccessReason::BillingActionRequired
                )
            {
                return Err(model_access_projection_conflict(
                    access,
                    "action_required has an invalid reason or still exposes an effective Offering",
                ));
            }
            (
                ModelAccessStatus::ActionRequired,
                Some(*reason),
                false,
                None,
            )
        }
        ModelAccessAvailability::Unavailable {
            reason,
            retry_after_seconds,
        } => {
            if has_offerings
                || !matches!(
                    reason,
                    ModelAccessReason::ConnectionUnavailable | ModelAccessReason::DeviceOffline
                )
            {
                return Err(model_access_projection_conflict(
                    access,
                    "unavailable has an invalid reason or still exposes an effective Offering",
                ));
            }
            validate_retry_after(access, *retry_after_seconds)?;
            (
                ModelAccessStatus::Unavailable,
                Some(*reason),
                false,
                *retry_after_seconds,
            )
        }
        ModelAccessAvailability::Disabled { reason } => {
            if *reason != ModelAccessReason::PolicyDisabled || has_offerings {
                return Err(model_access_projection_conflict(
                    access,
                    "disabled requires policy_disabled with no effective Offerings",
                ));
            }
            (ModelAccessStatus::Disabled, Some(*reason), false, None)
        }
    };
    let actions = recovery_actions(access.kind, status, reason);
    Ok(ProjectedModelAccessAvailability {
        status,
        reason,
        usable,
        retry_after_seconds,
        actions,
    })
}

/// Build the user-facing Model Access projection from declared product
/// sources and the effective Offerings admitted for this principal.
///
/// An Offering cannot silently redefine the kind, label, or placement of its
/// access source. That mismatch is a contract error rather than a UI guess.
pub fn project_model_access(
    declared: Vec<DeclaredModelAccess>,
    offerings: Vec<ModelListItemResponse>,
    observed_at: String,
) -> crate::service_error::ServiceResult<ModelAccessProjectionResponse> {
    project_model_access_with_default(declared, offerings, None, observed_at)
}

/// Build Model Access while resolving an optional scoped provider candidate.
pub fn project_model_access_with_default(
    declared: Vec<DeclaredModelAccess>,
    offerings: Vec<ModelListItemResponse>,
    provider_default: Option<ModelDefaultCandidate>,
    observed_at: String,
) -> crate::service_error::ServiceResult<ModelAccessProjectionResponse> {
    let default_catalog = offerings.clone();
    project_model_access_page_with_default_catalog(
        declared,
        offerings,
        None,
        &default_catalog,
        provider_default,
        observed_at,
        astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
    )
}

/// Project one catalog page while retaining the global visible Offering count.
pub fn project_model_access_page(
    declared: Vec<DeclaredModelAccess>,
    offerings: Vec<ModelListItemResponse>,
    total_offerings: Option<u32>,
    observed_at: String,
) -> crate::service_error::ServiceResult<ModelAccessProjectionResponse> {
    let default_catalog = offerings.clone();
    project_model_access_page_with_default_catalog(
        declared,
        offerings,
        total_offerings,
        &default_catalog,
        None,
        observed_at,
        astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
    )
}

/// Project a page while resolving its default against the complete effective
/// catalog. Pagination cannot invalidate a default on a later page.
pub fn project_model_access_page_with_default_catalog(
    declared: Vec<DeclaredModelAccess>,
    mut offerings: Vec<ModelListItemResponse>,
    total_offerings: Option<u32>,
    default_catalog: &[ModelListItemResponse],
    provider_default: Option<ModelDefaultCandidate>,
    observed_at: String,
    purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
) -> crate::service_error::ServiceResult<ModelAccessProjectionResponse> {
    let mut accesses = BTreeMap::new();
    for access in declared {
        if let Some(existing) = accesses.insert(access.id.clone(), access.clone())
            && existing != access
        {
            return Err(crate::service_error::ServiceError::conflict(format!(
                "Model Access '{}' was declared with inconsistent product facts",
                access.id
            )));
        }
    }

    // Keep the wire page in the same canonical order as ModelListCursor.
    // Re-sorting a seek-paginated page by access identity would make its
    // continuation cursor describe a different order from the returned data.
    sort_model_list_item_responses(&mut offerings);

    let mut offering_ids = BTreeSet::new();
    for offering in &offerings {
        validate_model_offering_id(&offering.offering_id).map_err(|_| {
            crate::service_error::ServiceError::invalid(format!(
                "effective Offering has invalid identity: {:?}",
                offering.offering_id
            ))
        })?;
        if !offering.is_active {
            return Err(crate::service_error::ServiceError::invalid(format!(
                "inactive Offering '{}' cannot appear in the effective catalog",
                offering.offering_id
            )));
        }
        if !offering_ids.insert(offering.offering_id.clone()) {
            return Err(crate::service_error::ServiceError::conflict(format!(
                "effective Offering '{}' was projected more than once",
                offering.offering_id
            )));
        }
        let Some(access) = accesses.get(&offering.access_id) else {
            return Err(crate::service_error::ServiceError::invalid(format!(
                "Offering '{}' references undeclared Model Access '{}'",
                offering.offering_id, offering.access_id
            )));
        };
        if access.kind != offering.access_kind
            || access.label != offering.access_label
            || access.execution_placement != offering.execution_placement
        {
            return Err(crate::service_error::ServiceError::conflict(format!(
                "Offering '{}' conflicts with Model Access '{}'",
                offering.offering_id, offering.access_id
            )));
        }
    }

    // Access counts describe the complete effective catalog, not the current
    // seek-paginated page.  Counting the page (or assigning the aggregate
    // total to every access) makes a mixed self-hosted/Cloud-BYOK catalog
    // internally inconsistent and causes strict clients to reject it.
    let mut counts = BTreeMap::<String, u32>::new();
    for offering in default_catalog {
        let Some(access) = accesses.get(&offering.access_id) else {
            return Err(crate::service_error::ServiceError::invalid(format!(
                "Offering '{}' references undeclared Model Access '{}'",
                offering.offering_id, offering.access_id
            )));
        };
        if access.kind != offering.access_kind
            || access.label != offering.access_label
            || access.execution_placement != offering.execution_placement
        {
            return Err(crate::service_error::ServiceError::conflict(format!(
                "Offering '{}' conflicts with Model Access '{}'",
                offering.offering_id, offering.access_id
            )));
        }
        let count = counts.entry(offering.access_id.clone()).or_default();
        *count = count.saturating_add(1);
    }
    if let Some(total) = total_offerings
        && usize::try_from(total).ok() != Some(default_catalog.len())
    {
        return Err(crate::service_error::ServiceError::conflict(format!(
            "effective catalog advertised {total} Offerings but supplied {} for projection",
            default_catalog.len()
        )));
    }

    let accesses: Vec<ModelAccessViewResponse> = accesses
        .into_values()
        .map(|access| {
            let available_model_count = counts.get(&access.id).copied().unwrap_or_default();
            let availability = project_access_availability(&access, available_model_count)?;
            Ok(ModelAccessViewResponse {
                id: access.id,
                kind: access.kind,
                label: access.label,
                execution_placement: access.execution_placement,
                status: availability.status,
                reason: availability.reason,
                usable: availability.usable,
                retry_after_seconds: availability.retry_after_seconds,
                available_model_count,
                actions: availability.actions,
            })
        })
        .collect::<crate::service_error::ServiceResult<_>>()?;

    // Default selection is a catalog fact, not a caller-order fact. Resolve
    // against the same canonical order used by seek pagination even when the
    // caller supplied an unsorted complete catalog.
    let mut canonical_default_catalog = default_catalog.to_vec();
    sort_model_list_item_responses(&mut canonical_default_catalog);
    let default_resolution =
        resolve_model_default(&canonical_default_catalog, provider_default, purpose);
    let default_offering_id = match &default_resolution {
        ModelDefaultResolution::Selected { offering_id, .. } => Some(offering_id.clone()),
        ModelDefaultResolution::Missing | ModelDefaultResolution::Invalid { .. } => None,
    };

    #[derive(Serialize)]
    struct CatalogRevisionFacts<'a> {
        accesses: &'a [ModelAccessViewResponse],
        offerings: &'a [ModelListItemResponse],
        default_offering_id: &'a Option<String>,
        default_resolution: &'a ModelDefaultResolution,
    }
    let revision_bytes = serde_json::to_vec(&CatalogRevisionFacts {
        accesses: &accesses,
        offerings: &offerings,
        default_offering_id: &default_offering_id,
        default_resolution: &default_resolution,
    })
    .map_err(|error| {
        crate::service_error::ServiceError::with_source(
            crate::service_error::ServiceErrorKind::Internal,
            "failed to serialize Model Access catalog revision facts",
            error,
        )
    })?;
    let catalog_revision = format!("sha256:{:x}", Sha256::digest(revision_bytes));

    let page_len = u32::try_from(offerings.len()).unwrap_or(u32::MAX);
    Ok(ModelAccessProjectionResponse {
        accesses,
        offerings,
        default_offering_id,
        default_resolution: Some(default_resolution),
        next_cursor: None,
        limit: page_len.max(1),
        total: total_offerings.unwrap_or(page_len),
        catalog_revision,
        observed_at,
    })
}

fn sort_model_list_item_responses(offerings: &mut [ModelListItemResponse]) {
    offerings.sort_by(|left, right| {
        left.provider
            .cmp(&right.provider)
            .then_with(|| left.name.cmp(&right.name))
            .then_with(|| left.offering_id.cmp(&right.offering_id))
    });
}

/// Resolve a source-scoped candidate only against the catalog it was admitted
/// to.  This is intentionally the sole default-precedence point: callers may
/// supply candidates but cannot select a fallback themselves.
fn resolve_model_default(
    offerings: &[ModelListItemResponse],
    provider_default: Option<ModelDefaultCandidate>,
    purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
) -> ModelDefaultResolution {
    match provider_default {
        Some(candidate) if validate_model_offering_id(&candidate.offering_id).is_err() => {
            ModelDefaultResolution::Invalid {
                reason: ModelDefaultInvalidReason::InvalidOfferingId,
            }
        }
        Some(candidate)
            if offerings.iter().any(|offering| {
                offering.offering_id == candidate.offering_id
                    && purpose.supports_provider(&offering.provider)
            }) =>
        {
            ModelDefaultResolution::Selected {
                offering_id: candidate.offering_id,
                source: candidate.source,
                scope: candidate.scope,
            }
        }
        Some(_) => ModelDefaultResolution::Invalid {
            reason: ModelDefaultInvalidReason::NotEffectiveOffering,
        },
        None => match offerings
            .iter()
            .find(|offering| purpose.supports_provider(&offering.provider))
        {
            Some(offering) => ModelDefaultResolution::Selected {
                offering_id: offering.offering_id.clone(),
                source: ModelDefaultSource::Astra,
                scope: ModelDefaultScope::EffectiveCatalog,
            },
            None => ModelDefaultResolution::Missing,
        },
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn personal_cache_policy_only_covers_native_responses() {
        use astra_core::model_wire::LlmProviderProtocol::{OpenAiCompatible, OpenAiResponses};
        assert!(
            personal_model_cache_capability("openai", OPENAI_BYOK_BASE_URL, Some(OpenAiResponses))
                .is_some()
        );
        for (provider, base, protocol) in [
            ("openai", OPENAI_BYOK_BASE_URL, None),
            ("openai", OPENAI_BYOK_BASE_URL, Some(OpenAiCompatible)),
            (
                "openai",
                "https://gateway.example/v1",
                Some(OpenAiResponses),
            ),
            (
                "openai-compatible",
                OPENAI_BYOK_BASE_URL,
                Some(OpenAiResponses),
            ),
            (
                "deepseek",
                "https://api.deepseek.com",
                Some(OpenAiResponses),
            ),
            ("chatgpt", OPENAI_BYOK_BASE_URL, Some(OpenAiResponses)),
        ] {
            assert!(
                personal_model_cache_capability(provider, base, protocol).is_none(),
                "{provider} {base} {protocol:?}"
            );
        }
    }

    #[test]
    fn connectivity_timeout_defaults_and_bounds() {
        for input in [None, Some(""), Some("0"), Some("61"), Some("bad")] {
            assert_eq!(connectivity_timeout(input), Duration::from_secs(15));
        }
        assert_eq!(connectivity_timeout(Some("60")), Duration::from_secs(60));
    }

    #[tokio::test]
    async fn responses_connectivity_and_thinking_use_distinct_evidence() {
        use axum::{
            Json, Router,
            body::{Body, Bytes},
            http::{HeaderMap, Response},
            routing::post,
        };
        use futures_util::StreamExt;
        let app = Router::new().route("/responses", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(body["stream"], true);
            assert_eq!(body["max_output_tokens"], 1024);
            assert_eq!(body["reasoning"]["effort"], "high");
            assert_eq!(headers["x-probe"], "fixture");
            let item = serde_json::json!({"type":"message","id":"msg-1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"391","annotations":[]}]});
            let reasoning = serde_json::json!({"type":"reasoning","id":"reason-1","summary":[]});
            let events = if body["model"] == "done-first" {
                format!("data: [DONE]\n\ndata: {}\n\n", serde_json::json!({"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[item]}}))
            } else if matches!(body["model"].as_str(), Some("truncated" | "empty")) {
                let output_tokens = if body["model"] == "truncated" { 32 } else { 0 };
                format!("data: {}\n\n", serde_json::json!({"type":"response.incomplete","response":{"id":"resp-1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[],"usage":{"output_tokens":output_tokens}}}))
            } else {
                format!("data:\n\ndata: {}\n\ndata: {}\n\ndata: {}\n\n", serde_json::json!({"type":"response.output_item.done","output_index":0,"item":reasoning}), serde_json::json!({"type":"response.output_item.done","output_index":1,"item":item}), serde_json::json!({"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[]}}))
            };
            let stream = futures_util::stream::once(async move { Ok::<Bytes, std::convert::Infallible>(Bytes::from(events)) }).chain(futures_util::stream::pending());
            Response::new(Body::from_stream(stream))
        })).route("/rate-limit", post(|| async {
            "data: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"private\"}}\n\n"
        })).route("/incomplete", post(|| async { "data: {\"type\":\"response.created\"}\n\n" }))
        .route("/terminal-eof", post(|| async {
            format!("data: {}\n", serde_json::json!({"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}}))
        }))
        .route("/refusal", post(|| async {
            let item = serde_json::json!({"type":"message","id":"refusal-1","role":"assistant","status":"completed","content":[{"type":"refusal","refusal":"cannot comply"}]});
            let reasoning = serde_json::json!({"type":"reasoning","id":"reason-1","summary":[]});
            format!("data: {}\n\ndata: {}\n\ndata: {}\n\n", serde_json::json!({"type":"response.output_item.done","output_index":0,"item":reasoning}), serde_json::json!({"type":"response.output_item.done","output_index":1,"item":item}), serde_json::json!({"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[]}}))
        }));
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        let headers = Map::from_iter([("x-probe".into(), Value::String("fixture".into()))]);
        assert!(
            tokio::time::timeout(
                Duration::from_secs(2),
                probe_responses(
                    DEFAULT_PROBE_TIMEOUT,
                    &client,
                    &format!("{base}/responses"),
                    "model",
                    "key",
                    Some(&headers),
                    Some("high")
                )
            )
            .await
            .unwrap()
            .is_ok()
        );
        assert!(
            probe_responses(
                DEFAULT_PROBE_TIMEOUT,
                &client,
                &format!("{base}/incomplete"),
                "model",
                "key",
                None,
                None
            )
            .await
            .is_err()
        );
        let failure = probe_responses(
            DEFAULT_PROBE_TIMEOUT,
            &client,
            &format!("{base}/rate-limit"),
            "model",
            "key",
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            failure,
            ModelProbeError::Provider(StatusCode::TOO_MANY_REQUESTS)
        ));
        let (status, Json(error)) = failure.response("openai", None);
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            error.error_code.as_deref(),
            Some("model_probe_rate_limited")
        );
        assert!(!error.detail.contains("HTTP 429"));
        assert!(
            probe_responses(
                DEFAULT_PROBE_TIMEOUT,
                &client,
                &format!("{base}/terminal-eof"),
                "model",
                "key",
                None,
                None
            )
            .await
            .is_ok()
        );
        assert!(
            tokio::time::timeout(
                Duration::from_secs(2),
                probe_responses(
                    DEFAULT_PROBE_TIMEOUT,
                    &client,
                    &format!("{base}/responses"),
                    "done-first",
                    "key",
                    Some(&headers),
                    Some("high")
                )
            )
            .await
            .unwrap()
            .is_err()
        );
        let truncated = probe_responses(
            DEFAULT_PROBE_TIMEOUT,
            &client,
            &format!("{base}/responses"),
            "truncated",
            "key",
            Some(&headers),
            Some("high"),
        )
        .await
        .unwrap();
        assert_eq!(truncated.finish_reason.as_deref(), Some("length"));
        assert!(
            probe_responses(
                DEFAULT_PROBE_TIMEOUT,
                &client,
                &format!("{base}/responses"),
                "empty",
                "key",
                Some(&headers),
                Some("high")
            )
            .await
            .is_err()
        );
        let incomplete_observation = probe_thinking_behavior_with_protocol(
            "openai",
            "truncated",
            "key",
            Some(&base),
            Some(&headers),
            Some("high"),
            Some(ThinkingProtocol::ResponsesReasoning),
        )
        .await;
        assert_eq!(incomplete_observation.capability, ThinkingCapability::None);
        assert!(incomplete_observation.error.is_some());
        assert!(
            probe_responses(
                DEFAULT_PROBE_TIMEOUT,
                &client,
                &format!("{base}/refusal"),
                "model",
                "key",
                None,
                Some("high")
            )
            .await
            .is_err()
        );
        let observation = probe_thinking_behavior_with_protocol(
            "openai",
            "model",
            "key",
            Some(&base),
            Some(&headers),
            Some("high"),
            Some(ThinkingProtocol::ResponsesReasoning),
        )
        .await;
        assert_eq!(observation.capability, ThinkingCapability::EffortOnly);
        assert!(observation.error.is_none());
        server.abort();
    }

    #[test]
    fn successful_model_probe_requires_the_selected_protocol_shape() {
        for (provider, valid) in [
            (
                "openai",
                serde_json::json!({"choices":[{"message":{"content":"ok"}}]}),
            ),
            (
                "anthropic",
                serde_json::json!({"content":[{"type":"text","text":"ok"}]}),
            ),
            (
                "bedrock",
                serde_json::json!({"output":{"message":{"content":[{"text":"ok"}]}}}),
            ),
            (
                "typesafe",
                serde_json::json!({"model":"model","answers":{"connected":{"type":"noul","noul":0.9}}}),
            ),
        ] {
            assert!(valid_probe_response(provider, &valid), "{provider}");
            for invalid in [
                serde_json::json!({}),
                serde_json::json!({"status":"ok"}),
                serde_json::json!({"error":{"message":"no"}}),
            ] {
                assert!(
                    !valid_probe_response(provider, &invalid),
                    "{provider}: {invalid}"
                );
            }
        }
        assert!(!valid_probe_response(
            "openai",
            &serde_json::json!({"choices":[{"message":{"content":[]}}]})
        ));
        assert!(!valid_probe_response(
            "openai",
            &serde_json::json!({"choices":[{"message":{"content":[{"type":"text","text":"ok"}]}}]})
        ));
        assert!(!valid_probe_response(
            "openai",
            &serde_json::json!({"choices":[{"message":{"tool_calls":[{}]}}]})
        ));
        assert!(!valid_probe_response(
            "bedrock",
            &serde_json::json!({"output":{"message":{"content":[{"reasoningContent":{}}]}}})
        ));
        for content in [Value::Null, serde_json::json!("hello")] {
            assert!(!valid_probe_response(
                "openai",
                &serde_json::json!({
                    "choices":[{"message":{"content":content,"tool_calls":[{"id":"1","function":{"name":"bash","arguments":"{}"}}]}}]
                })
            ));
        }
        let later_choice_is_valid = serde_json::json!({"choices":[
            {"message":{"tool_calls":[{"id":"1","function":{"name":"bash","arguments":"{}"}}]},"finish_reason":"tool_calls"},
            {"message":{"content":"ok"},"finish_reason":"stop"}
        ]});
        assert!(!valid_probe_response("openai", &later_choice_is_valid));
        let first_choice_is_truncated = serde_json::json!({"choices":[
            {"message":{"content":"partial"},"finish_reason":"length"},
            {"message":{"content":"ok"},"finish_reason":"stop"}
        ]});
        assert!(valid_probe_response("openai", &first_choice_is_truncated));
        for (provider, partial) in [
            (
                "openai",
                serde_json::json!({"choices":[{"message":{"content":null,"reasoning_content":"thinking"},"finish_reason":"length"}]}),
            ),
            (
                "openai",
                serde_json::json!({"choices":[{"message":{"content":null},"finish_reason":"length"}],"usage":{"completion_tokens_details":{"reasoning_tokens":32}}}),
            ),
            (
                "anthropic",
                serde_json::json!({"content":[{"type":"thinking","thinking":"working"}],"stop_reason":"max_tokens"}),
            ),
            (
                "bedrock",
                serde_json::json!({"output":{"message":{"content":[{"reasoningContent":{"reasoningText":{"text":"working"}}}]}},"stopReason":"max_tokens"}),
            ),
        ] {
            assert!(valid_probe_response(provider, &partial), "{provider}");
        }
        for parts in [
            serde_json::json!([{"toolUse":{"toolUseId":"1","name":"bash","input":{}}}]),
            serde_json::json!([{"text":"hello"},{"toolUse":{"toolUseId":"1","name":"bash","input":{}}}]),
        ] {
            assert!(!valid_probe_response(
                "bedrock",
                &serde_json::json!({"output":{"message":{"content":parts}}})
            ));
        }
        assert!(!valid_probe_response(
            "anthropic",
            &serde_json::json!({
                "content":[{"type":"text","text":"hello"},{"type":"tool_use","id":"1","name":"bash","input":{}}]
            })
        ));
        for invalid in [
            serde_json::json!({"model":" ","answers":{"connected":{"type":"noul","noul":0.9}}}),
            serde_json::json!({"model":"m","answers":{"connected":{"type":"noul","noul":0.9},"extra":{"type":"noul","noul":0.9}}}),
            serde_json::json!({"model":"m","answers":{"connected":{"type":"noul","noul":0.9,"extra":true}}}),
            serde_json::json!({"model":"m","answers":{"connected":{"type":"noul","noul":1.1}}}),
        ] {
            assert!(!valid_probe_response("typesafe", &invalid), "{invalid}");
        }
        assert!(!valid_probe_response(
            "openai",
            &serde_json::json!({"choices":[{"message":{"content":"  "}}]})
        ));
        assert!(valid_probe_response(
            "openai",
            &serde_json::json!({"choices":[{"message":{"content":"partial"},"finish_reason":"length"}]})
        ));
        assert!(valid_probe_response(
            "anthropic",
            &serde_json::json!({"content":[{"type":"text","text":"partial"}],"stop_reason":"max_tokens"})
        ));
        assert!(valid_probe_response(
            "bedrock",
            &serde_json::json!({"output":{"message":{"content":[{"text":"partial"}]}},"stopReason":"max_tokens"})
        ));
        for invalid in [
            serde_json::json!({"choices":[{"message":{"content":null,"reasoning_content":""},"finish_reason":"length"}]}),
            serde_json::json!({"choices":[{"message":{"content":null,"reasoning_content":"thinking"},"finish_reason":"stop"}]}),
            serde_json::json!({"choices":[{"message":{"content":"partial","refusal":"no"},"finish_reason":"length"}]}),
            serde_json::json!({"choices":[{"message":{"content":"partial"},"finish_reason":"content_filter"}]}),
            serde_json::json!({"choices":[{"message":{"content":"partial"},"finish_reason":42}]}),
            serde_json::json!({"choices":[{"message":{"role":"user","content":"partial"},"finish_reason":"length"}]}),
            serde_json::json!({"choices":[{"message":{"content":[],"reasoning_content":"thinking"},"finish_reason":"length"}]}),
            serde_json::json!({"choices":[{"message":{"content":null},"finish_reason":"length"},{"message":{"content":"other"},"finish_reason":"stop"}],"usage":{"reasoning_tokens":32}}),
        ] {
            assert!(!valid_probe_response("openai", &invalid), "{invalid}");
        }
    }

    #[tokio::test]
    async fn responses_probe_preserves_provider_access_errors() {
        use axum::{Router, extract::Path, routing::post};

        let app = Router::new().route(
            "/{code}/responses",
            post(|Path(code): Path<String>| async move {
                format!(
                    "data: {}\n\n",
                    serde_json::json!({"type":"error","error":{"code":code,"message":"private-provider-text"}})
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for (code, expected_code, expected_detail) in [
            (
                "invalid_api_key",
                "model_probe_credentials_or_access",
                "credentials",
            ),
            ("insufficient_quota", "model_probe_quota_exhausted", "quota"),
            ("unknown-private-code", "model_probe_response", "rejected"),
        ] {
            let base = format!("http://{address}/{code}");
            let failure = validate_connectivity_for_protocol(
                "openai",
                "model",
                "key",
                Some(&base),
                None,
                None,
                Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses),
            )
            .await
            .unwrap_err();
            let (status, Json(error)) = failure.response("openai", None);
            assert_eq!(
                status,
                if code == "unknown-private-code" {
                    StatusCode::BAD_GATEWAY
                } else {
                    StatusCode::BAD_REQUEST
                }
            );
            assert_eq!(error.error_code.as_deref(), Some(expected_code));
            assert!(error.detail.contains(expected_detail), "{}", error.detail);
            assert!(!error.detail.contains("private"));
            assert!(!error.detail.contains("HTTP"));
        }
        let gateway_headers = Map::from_iter([(
            MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER.into(),
            Value::String(MOI_MODEL_GATEWAY_ERROR_CONTRACT_V1.into()),
        )]);
        let failure = probe_responses(
            DEFAULT_PROBE_TIMEOUT,
            &reqwest::Client::new(),
            &format!("http://{address}/insufficient_quota/responses"),
            "model",
            "key",
            Some(&gateway_headers),
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(failure, ModelProbeError::Response(_)));
        server.abort();
    }

    #[test]
    fn thinking_probe_error_detail_cuts_on_char_boundary() {
        // Byte 300 falls inside the 100th three-byte character.
        let text = format!("a{}", "错".repeat(120));
        let detail = thinking_probe_error_detail(&text);
        assert_eq!(detail, format!("a{}", "错".repeat(99)));
        assert_eq!(thinking_probe_error_detail("short"), "short");
    }

    #[tokio::test]
    async fn anthropic_thinking_probe_survives_non_ascii_error_body() {
        use axum::{Router, routing::post};

        let app = Router::new().route(
            "/v1/messages",
            post(|| async { (StatusCode::BAD_REQUEST, format!("a{}", "错".repeat(120))) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let base = format!("http://{address}");
        let result = probe_anthropic(&reqwest::Client::new(), "model", "key", Some(&base)).await;
        server.abort();
        assert_eq!(result.capability, ThinkingCapability::Both);
        assert_eq!(
            result.error.as_deref(),
            Some(format!("Anthropic probe 400 (assuming Both): a{}", "错".repeat(99)).as_str())
        );
    }

    #[tokio::test]
    async fn model_probe_reports_safe_actionable_errors_for_both_wire_protocols() {
        use astra_core::model_wire::LlmProviderProtocol;
        use axum::{Router, extract::Path, routing::post};

        async fn reject(Path(status): Path<u16>) -> (StatusCode, &'static str) {
            (StatusCode::from_u16(status).unwrap(), "provider-secret")
        }
        let app = Router::new()
            .route("/{status}/responses", post(reject))
            .route("/{status}/chat/completions", post(reject))
            .route(
                "/embedded/chat/completions",
                post(|| async { Json(serde_json::json!({"error":{"message":"provider-secret"}})) }),
            )
            .route(
                "/oversize/chat/completions",
                post(|| async { "x".repeat(1024 * 1024 + 1) }),
            )
            .route(
                "/empty/chat/completions",
                post(|| async { Json(serde_json::json!({})) }),
            )
            .route(
                "/unrelated/chat/completions",
                post(|| async { Json(serde_json::json!({"status":"ok"})) }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for protocol in [None, Some(LlmProviderProtocol::OpenAiResponses)] {
            for (upstream, expected_status, expected_code) in [
                (
                    401,
                    StatusCode::BAD_REQUEST,
                    "model_probe_credentials_or_access",
                ),
                (
                    403,
                    StatusCode::BAD_REQUEST,
                    "model_probe_credentials_or_access",
                ),
                (402, StatusCode::BAD_REQUEST, "model_probe_quota_exhausted"),
                (404, StatusCode::BAD_REQUEST, "model_probe_request_rejected"),
                (408, StatusCode::GATEWAY_TIMEOUT, "model_probe_timeout"),
                (
                    429,
                    StatusCode::TOO_MANY_REQUESTS,
                    "model_probe_rate_limited",
                ),
                (503, StatusCode::BAD_GATEWAY, "model_probe_upstream"),
            ] {
                let base = format!("http://{address}/{upstream}?token=url-secret");
                let failure = validate_connectivity_for_protocol(
                    "openai",
                    "model",
                    "credential-secret",
                    Some(&base),
                    None,
                    None,
                    protocol,
                )
                .await
                .expect_err("provider must reject probe");
                let (status, Json(error)) = failure.response("openai", None);
                assert_eq!(status, expected_status, "{protocol:?} {upstream}");
                assert_eq!(error.error_code.as_deref(), Some(expected_code));
                assert!(error.detail.contains(&format!("HTTP {upstream}")));
                for secret in ["provider-secret", "credential-secret", "url-secret"] {
                    assert!(!error.detail.contains(secret), "{}", error.detail);
                }
            }
        }
        for path in ["200", "embedded", "oversize", "empty", "unrelated"] {
            let failure = validate_connectivity_for_protocol(
                "openai",
                "model",
                "credential-secret",
                Some(&format!("http://{address}/{path}")),
                None,
                None,
                None,
            )
            .await
            .expect_err("an invalid 2xx response must not count as a successful probe");
            let (status, Json(error)) = failure.response("openai", None);
            assert_eq!(status, StatusCode::BAD_GATEWAY);
            assert_eq!(error.error_code.as_deref(), Some("model_probe_response"));
            assert!(!error.detail.contains("provider-secret"));
        }
        server.abort();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let error = probe_responses(
            DEFAULT_PROBE_TIMEOUT,
            &reqwest::Client::builder().no_proxy().build().unwrap(),
            &format!("http://{address}/responses?token=url-secret"),
            "model",
            "credential-secret",
            None,
            None,
        )
        .await
        .unwrap_err();
        let (status, Json(error)) = error.response("openai", None);
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(error.error_code.as_deref(), Some("model_probe_network"));
        assert!(!error.detail.contains("url-secret"));
        assert!(!error.detail.contains("credential-secret"));

        let rcgen::CertifiedKey { cert, key_pair } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(key_pair.serialize_der()).into();
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _ = tokio_rustls::TlsAcceptor::from(Arc::new(tls))
                .accept(tcp)
                .await;
        });
        let error = probe_responses(
            DEFAULT_PROBE_TIMEOUT,
            &reqwest::Client::builder().no_proxy().build().unwrap(),
            &format!("https://{address}/responses"),
            "model",
            "credential-secret",
            None,
            None,
        )
        .await
        .unwrap_err();
        let (status, Json(error)) = error.response("openai", None);
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(
            error.detail.contains("TLS connection failed"),
            "{}",
            error.detail
        );
        assert!(!error.detail.contains("credential-secret"));
        server.await.unwrap();
    }

    #[test]
    fn probe_endpoint_equivalence_respects_provider_defaults() {
        assert!(unchanged_probe_endpoint(
            "openai",
            None,
            "https://api.openai.com/v1"
        ));
        assert!(!unchanged_probe_endpoint(
            "anthropic",
            None,
            "https://api.openai.com/v1"
        ));
        assert!(unchanged_probe_endpoint(
            "anthropic",
            Some("https://fixture.test"),
            "https://fixture.test"
        ));
        assert!(!unchanged_probe_endpoint(
            "openai",
            None,
            "https://other.test"
        ));
    }

    #[test]
    fn responses_protocol_resolves_reasoning() {
        let quirks: QuirksData =
            serde_json::from_value(serde_json::json!({"inference_protocol":"openai_responses"}))
                .unwrap();
        assert_eq!(
            offering_thinking_protocol(&quirks, "openai", "https://api.openai.com/v1", "model"),
            ThinkingProtocol::ResponsesReasoning
        );
        assert!(validate_inference_config("openai", &quirks).is_ok());
        let mut declared = quirks.clone();
        declared.supported_reasoning_efforts = Some(vec!["high".into(), "max".into()]);
        assert!(validate_inference_config("openai", &declared).is_ok());
        assert_eq!(
            declared_reasoning_capability(&declared),
            Some(ThinkingCapability::EffortOnly)
        );
        declared.supported_reasoning_efforts = Some(vec!["none".into(), "high".into()]);
        assert_eq!(
            declared_reasoning_capability(&declared),
            Some(ThinkingCapability::Both)
        );
        declared.supported_reasoning_efforts = Some(vec!["minimal".into()]);
        assert!(validate_inference_config("openai", &declared).is_err());
        declared.supported_reasoning_efforts = Some(vec!["max".into(), "max".into()]);
        assert!(validate_inference_config("openai", &declared).is_err());
        assert!(validate_inference_config("anthropic", &quirks).is_err());
        let mut invalid = quirks;
        invalid.fixed_temperature = Some(0.7);
        assert!(validate_inference_config("openai", &invalid).is_err());
        invalid.fixed_temperature = None;
        invalid.prompt_cache_capability = Some(serde_json::from_value(serde_json::json!({
            "schema_version":2, "protocol":"openai_auto_prefix", "volatile_placement":"append_only_user_tail",
            "volatile_delivery":"required_only", "reuse_scope":"conversation_turns"
        })).unwrap());
        assert!(validate_inference_config("openai", &invalid).is_ok());
    }

    #[test]
    fn responses_scope_tracks_the_effective_route() {
        let mut model = sample_resolved_active_model("model");
        let encryptor = FernetTokenEncryptor::new("test-scope-secret").unwrap();
        let scope_key = ResponseScopeKey::for_model(&encryptor, "model");
        assert_eq!(format!("{scope_key:?}"), "<redacted>");
        model.response_scope_key = Some(scope_key);
        model.base_url = "https://EXAMPLE.test:443/v1".into();
        let admit = |offering: &str, model| {
            AdmittedModelExecution::from_offering(ResolvedModelOffering {
                offering_id: offering.into(),
                model,
            })
        };
        let expected = admit("offering-a", model.clone()).unwrap().response_scope;
        assert_ne!(
            expected,
            admit("offering-b", model.clone()).unwrap().response_scope
        );
        assert!(!format!("{model:?}").contains("test-scope-secret"));

        let mut equivalent = model.clone();
        equivalent.base_url = "https://example.test/v1/".into();
        equivalent.request_headers = Some(
            serde_json::json!({"Authorization":"Bearer sk-test"})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert_eq!(
            expected,
            admit("offering-a", equivalent.clone())
                .unwrap()
                .response_scope
        );
        equivalent.api_key = "unused-key".into();
        assert_eq!(
            expected,
            admit("offering-a", equivalent).unwrap().response_scope
        );
        let mut backslash = model.clone();
        backslash.base_url = "https://example.test/v1\\".into();
        assert_eq!(
            expected,
            admit("offering-a", backslash).unwrap().response_scope
        );

        let mut userinfo = model.clone();
        userinfo.base_url = "https://user:pass@example.test/v1".into();
        let mut encoded_userinfo = userinfo.clone();
        encoded_userinfo.base_url = "https://%75ser:%70ass@example.test/v1".into();
        assert_eq!(
            admit("offering-a", userinfo).unwrap().response_scope,
            admit("offering-a", encoded_userinfo)
                .unwrap()
                .response_scope
        );
        let mut first_fragment = model.clone();
        first_fragment.base_url = "https://example.test/v1#first".into();
        let mut second_fragment = first_fragment.clone();
        second_fragment.base_url = "https://example.test/v1#second".into();
        assert_eq!(
            expected,
            admit("offering-a", first_fragment.clone())
                .unwrap()
                .response_scope
        );
        assert_eq!(
            admit("offering-a", first_fragment).unwrap().response_scope,
            admit("offering-a", second_fragment).unwrap().response_scope
        );

        let mut changes = Vec::new();
        let mut changed = model.clone();
        changed.provider = "other".into();
        changes.push(changed);
        let mut changed = model.clone();
        changed.base_url = "https://other.test/v1".into();
        changes.push(changed);
        let mut changed = model.clone();
        changed.wire_model_name = Some("other".into());
        changes.push(changed);
        let mut changed = model.clone();
        changed.api_key = "different-key".into();
        changes.push(changed);
        let mut changed = model.clone();
        changed.response_scope_key = Some(ResponseScopeKey::for_model(&encryptor, "different"));
        changes.push(changed);
        for changed in changes {
            assert_ne!(
                expected,
                admit("offering-a", changed).unwrap().response_scope
            );
        }

        let mut invalid = model;
        invalid.base_url = "https://sensitive-user:sensitive-password@[".into();
        let error = admit("offering-a", invalid).unwrap_err();
        assert!(!error.contains("sensitive"));
    }

    #[test]
    fn deployment_mode_gate_is_explicit_and_fails_closed() {
        assert_eq!(deployment_mode_allows_shared_models(None), Ok(true));
        assert_eq!(
            deployment_mode_allows_shared_models(Some("self-hosted")),
            Ok(true)
        );
        assert_eq!(
            deployment_mode_allows_shared_models(Some("cloud-byok")),
            Ok(false)
        );
        for invalid in ["", "cloud", "CLOUD-BYOK", " cloud-byok "] {
            assert!(deployment_mode_allows_shared_models(Some(invalid)).is_err());
        }
    }

    fn test_model_list_item(provider: &str, name: &str, offering_id: &str) -> ModelListItem {
        ModelListItem {
            supports_image_input: false,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            offering_id: offering_id.to_string(),
            access_id: "self-hosted".to_string(),
            access_kind: ModelAccessKind::SelfHosted,
            access_label: "Self-hosted".to_string(),
            execution_placement: ModelExecutionPlacement::Server,
            name: name.to_string(),
            provider: provider.to_string(),
            description: None,
            is_active: true,
            context_window: 8_192,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        }
    }

    #[test]
    fn configured_name_admission_rejects_identity_drift() {
        let selector = ModelSelector::ConfiguredName {
            model_name: "selected-model".to_string(),
            source: Some("openai".to_string()),
        };
        let offering_id = "selected-offering".to_string();
        let catalog = [test_model_list_item(
            "openai",
            "selected-model",
            &offering_id,
        )];
        let selected = AdmittedModelExecution::from_offering(ResolvedModelOffering {
            offering_id: offering_id.clone(),
            model: sample_resolved_active_model("selected-model"),
        })
        .expect("admitted selection");

        validate_model_selector_admissions(
            std::slice::from_ref(&selector),
            std::slice::from_ref(&offering_id),
            Some(&catalog),
            std::slice::from_ref(&selected),
        )
        .expect("unchanged catalog identity is admitted");

        let changed_name = AdmittedModelExecution {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope: None,
            model_name: "different-model".to_string(),
            ..selected.clone()
        };
        let error = validate_model_selector_admissions(
            std::slice::from_ref(&selector),
            std::slice::from_ref(&offering_id),
            Some(&catalog),
            std::slice::from_ref(&changed_name),
        )
        .expect_err("admission must not silently change the selected model");
        assert_eq!(error.0, StatusCode::CONFLICT);

        let changed_source = AdmittedModelExecution {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope: None,
            source_identity: Some(ResolvedModelSourceIdentity {
                provider: "openai".to_string(),
                access_label: "Different source".to_string(),
            }),
            ..selected
        };
        let error = validate_model_selector_admissions(
            std::slice::from_ref(&selector),
            std::slice::from_ref(&offering_id),
            Some(&catalog),
            std::slice::from_ref(&changed_source),
        )
        .expect_err("admission must not silently change the selected source");
        assert_eq!(error.0, StatusCode::CONFLICT);
    }

    #[test]
    fn catalog_pricing_preserves_explicit_zero_and_unknown_rates() {
        let updated_at = "2026-09-23 12:00:00.000000";
        let priced = catalog_pricing_from_stored(
            r#"{"currency":"USD","unit":"per_token","prompt":0,"completion":0.000002,"cache_read":0.0000002}"#,
            updated_at,
        )
        .unwrap();
        assert_eq!(priced.prompt, 0.0);
        assert_eq!(priced.completion, 0.000002);
        assert_eq!(priced.cache_read, Some(0.0000002));
        assert_eq!(priced.cache_write, None);
        assert_eq!(priced.currency, "USD");
        assert_eq!(priced.unit, "per_token");
        assert_eq!(priced.source, "configured");
        assert_eq!(priced.configuration_updated_at, updated_at);

        for raw in [
            "null",
            "{}",
            r#"{"prompt":0}"#,
            r#"{"prompt":0,"completion":0}"#,
            r#"{"prompt":1,"completion":2}"#,
            r#"{"currency":"CNY","unit":"per_token","prompt":1,"completion":2}"#,
            r#"{"currency":"USD","unit":"per_million_tokens","prompt":1,"completion":2}"#,
            r#"{"currency":"USD","unit":"per_token","prompt":"0","completion":1}"#,
            r#"{"currency":"USD","unit":"per_token","prompt":-1,"completion":1}"#,
            r#"{"currency":"USD","unit":"per_token","prompt":1,"completion":2,"cache_read":-1}"#,
            r#"{"currency":"USD","unit":"per_token","prompt":1,"completion":2,"cache_write":"free"}"#,
            r#"{"currency":"USD","unit":"per_token","prompt":1e999,"completion":2}"#,
        ] {
            assert!(
                catalog_pricing_from_stored(raw, updated_at).is_none(),
                "{raw}"
            );
        }
        assert!(
            catalog_pricing_from_stored(
                r#"{"currency":"USD","unit":"per_token","prompt":0,"completion":0}"#,
                " "
            )
            .is_none()
        );
    }

    #[test]
    fn configured_price_requires_explicit_currency_unit_and_both_rates() {
        for raw in [
            r#"{"prompt":0,"completion":0}"#,
            r#"{"currency":"USD","unit":"per_token","prompt":0}"#,
            r#"{"currency":"CNY","unit":"per_token","prompt":0,"completion":0}"#,
        ] {
            if let Ok(price) = serde_json::from_str::<ConfiguredPricingData>(raw) {
                assert!(price.validate().is_err(), "{raw}");
            }
        }
        let price: ConfiguredPricingData = serde_json::from_str(
            r#"{"currency":"USD","unit":"per_token","prompt":0,"completion":0}"#,
        )
        .unwrap();
        assert!(price.validate().is_ok());
        assert_eq!(
            catalog_pricing_from_stored(&serde_json::to_string(&price).unwrap(), "2026-09-23")
                .unwrap()
                .prompt,
            0.0
        );
    }

    #[test]
    fn model_create_request_keeps_omitted_price_unknown() {
        let base = serde_json::json!({
            "name": "priced",
            "provider": "mock",
            "api_key": "fixture",
        });
        let omitted: ModelCreateRequest = serde_json::from_value(base.clone()).unwrap();
        assert!(omitted.pricing.is_none());
        let mut partial = base.clone();
        partial["pricing"] = serde_json::json!({
            "currency": "USD", "unit": "per_token", "prompt": 0.0
        });
        assert!(serde_json::from_value::<ModelCreateRequest>(partial).is_err());
        let mut explicit = base;
        explicit["pricing"] = serde_json::json!({
            "currency": "USD", "unit": "per_token", "prompt": 0.0, "completion": 0.0
        });
        assert!(
            serde_json::from_value::<ModelCreateRequest>(explicit)
                .unwrap()
                .pricing
                .unwrap()
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn catalog_revision_changes_with_configured_price_evidence() {
        let mut item = test_model_list_item("openai", "flash", "offer-1");
        let unknown = model_catalog_revision(&[item.clone()]);
        item.pricing = catalog_pricing_from_stored(
            r#"{"currency":"USD","unit":"per_token","prompt":0,"completion":0}"#,
            "2026-09-23 12:00:00.000000",
        );
        let free = model_catalog_revision(&[item.clone()]);
        assert_ne!(unknown, free);
        item.pricing.as_mut().unwrap().completion = 0.000002;
        assert_ne!(free, model_catalog_revision(&[item.clone()]));
        let changed_rate = model_catalog_revision(&[item.clone()]);
        item.pricing.as_mut().unwrap().configuration_updated_at = "2026-09-24".into();
        assert_ne!(changed_rate, model_catalog_revision(&[item]));
    }

    #[test]
    fn model_list_cursor_serializes_and_rejects_empty_fields() {
        let cursor = ModelListCursor {
            provider: " openai ".to_string(),
            model_name: " gpt-5 ".to_string(),
            model_id: " offer-1 ".to_string(),
        };
        let encoded = serde_json::to_string(&cursor).expect("serialize model list cursor");
        let decoded: ModelListCursor =
            serde_json::from_str(&encoded).expect("deserialize model list cursor");
        assert_eq!(decoded, cursor);
        assert_eq!(
            validate_model_list_cursor(&cursor).unwrap().provider,
            "openai"
        );

        for invalid in [
            ModelListCursor {
                provider: " ".to_string(),
                model_name: "gpt-5".to_string(),
                model_id: "offer-1".to_string(),
            },
            ModelListCursor {
                provider: "openai".to_string(),
                model_name: "".to_string(),
                model_id: "offer-1".to_string(),
            },
            ModelListCursor {
                provider: "openai".to_string(),
                model_name: "gpt-5".to_string(),
                model_id: "\t".to_string(),
            },
        ] {
            let (status, _) = validate_model_list_cursor(&invalid).unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
    }

    #[test]
    fn model_list_page_uses_stable_seek_order_and_continuation() {
        let items = vec![
            test_model_list_item("zeta", "same", "model-1"),
            test_model_list_item("alpha", "second", "model-3"),
            test_model_list_item("alpha", "first", "model-2"),
            test_model_list_item("alpha", "first", "model-1"),
        ];
        let first = model_list_page_from_items(items.clone(), 2, None).unwrap();
        assert_eq!(first.limit, 2);
        assert_eq!(first.total, 4);
        assert_eq!(
            first
                .items
                .iter()
                .map(|item| item.offering_id.as_str())
                .collect::<Vec<_>>(),
            vec!["model-1", "model-2"]
        );
        assert_eq!(
            first.next_cursor,
            Some(ModelListCursor {
                provider: "alpha".to_string(),
                model_name: "first".to_string(),
                model_id: "model-2".to_string(),
            })
        );

        let second = model_list_page_from_items(items, 2, first.next_cursor.clone()).unwrap();
        assert_eq!(second.total, 4);
        assert_eq!(
            second
                .items
                .iter()
                .map(|item| item.offering_id.as_str())
                .collect::<Vec<_>>(),
            vec!["model-3", "model-1"]
        );
        assert!(second.next_cursor.is_none());
    }

    #[test]
    fn model_list_seek_sql_and_limit_contract() {
        assert_eq!(validate_model_list_limit(0), 1);
        assert_eq!(
            validate_model_list_limit(u32::MAX),
            crate::pagination::MAX_API_LIST_LIMIT
        );
        assert_eq!(
            model_list_query_limit(crate::pagination::MAX_API_LIST_LIMIT),
            i64::from(crate::pagination::MAX_API_LIST_LIMIT) + 1
        );
        assert!(MODEL_LIST_ORDER_SQL.contains("provider ASC"));
        assert!(MODEL_LIST_ORDER_SQL.contains("model_name ASC"));
        assert!(MODEL_LIST_ORDER_SQL.contains("model_id ASC"));
        assert!(MODEL_LIST_CURSOR_SQL.contains("model_id > ?"));
        assert!(
            !MODEL_LIST_CURSOR_SQL
                .to_ascii_uppercase()
                .contains("OFFSET")
        );
        let paged_sql = format!(
            "SELECT {} FROM infra_llm_models WHERE {}{}{}",
            MODEL_LIST_SELECT_COLS, "is_active = 1", MODEL_LIST_CURSOR_SQL, MODEL_LIST_ORDER_SQL
        );
        assert!(
            paged_sql.contains("WHERE is_active = 1 AND (provider > ?"),
            "seek predicate must be separated from visibility predicate: {paged_sql}"
        );
    }

    #[test]
    fn offering_identity_is_exact_and_bounded() {
        assert_eq!(validate_model_offering_id("model-123"), Ok("model-123"));
        for invalid in ["", " model-123", "model-123 ", "model\n123"] {
            assert_eq!(
                validate_model_offering_id(invalid),
                Err(ModelOfferingResolutionError::InvalidOfferingId)
            );
        }
        let too_long = "x".repeat(65);
        assert_eq!(
            validate_model_offering_id(&too_long),
            Err(ModelOfferingResolutionError::InvalidOfferingId)
        );
    }

    #[test]
    fn offering_resolution_failures_have_stable_machine_codes() {
        let cases = [
            (
                ModelOfferingResolutionError::InvalidOfferingId,
                StatusCode::BAD_REQUEST,
                "model_selection_invalid",
            ),
            (
                ModelOfferingResolutionError::NotFound {
                    offering_id: "offer-missing".into(),
                },
                StatusCode::NOT_FOUND,
                "model_offering_not_found",
            ),
            (
                ModelOfferingResolutionError::Inactive {
                    offering_id: "offer-offline".into(),
                    model_name: "display-model".into(),
                },
                StatusCode::NOT_FOUND,
                "model_offering_unavailable",
            ),
            (
                ModelOfferingResolutionError::Backend("database unavailable".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                "model_catalog_unavailable",
            ),
        ];

        for (error, expected_status, expected_code) in cases {
            let (status, body) = model_offering_resolution_error_response(error);
            assert_eq!(status, expected_status);
            assert_eq!(body.error_code.as_deref(), Some(expected_code));
        }
    }

    #[test]
    fn cache_identity_separates_model_names_from_offering_ids() {
        let matrixone = MatrixOneSettings::mock();
        assert_ne!(
            ActiveLlmModelCacheKey::new(&matrixone, "same-value"),
            ActiveLlmModelCacheKey::for_offering_id(&matrixone, "same-value")
        );
    }

    #[test]
    fn admitted_execution_debug_output_redacts_credentials_and_endpoint() {
        let execution = AdmittedModelExecution::from_endpoint(
            "offer-private".to_string(),
            "private-model".to_string(),
            "openai".to_string(),
            "https://private.example/v1/chat/completions".to_string(),
            "Bearer top-secret".to_string(),
            Some(2_500),
            128_000,
        );

        let debug = format!("{execution:?}");
        assert!(!debug.contains("top-secret"));
        assert!(!debug.contains("private.example"));
        assert!(debug.contains("authorization"));
        assert!(debug.contains("completions_url_override_present: true"));
    }

    #[tokio::test]
    async fn active_model_resolution_requires_explicit_model_selection() {
        let encryptor = FernetTokenEncryptor::new("cJ8pxr3t6iJmSYqe6wD7vu2rN_C3ovGUxkC5H3NXFNY=")
            .expect("valid fernet key");

        let err = resolve_active_llm_model(&MatrixOneSettings::mock(), &encryptor, None, None)
            .await
            .expect_err("missing preferred model must fail before DB fallback");

        assert_eq!(err, REQUIRED_MODEL_SELECTION_ERROR);
    }

    fn sample_resolved_active_model(name: &str) -> ResolvedActiveLlmModel {
        ResolvedActiveLlmModel {
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope_key: None,
            supported_reasoning_efforts: None,
            price_snapshot: None,
            model_name: name.to_string(),
            wire_model_name: None,
            api_key: "sk-test".to_string(),
            base_url: "http://127.0.0.1:18080".to_string(),
            provider: "openai".to_string(),
            tags: Vec::new(),
            request_body_overrides: None,
            fixed_temperature: None,
            thinking_protocol: None,
            prompt_cache_capability: None,
            thinking_capability: None,
            context_window: Some(200_000),
            max_completion_tokens: Some(16_384),
            request_headers: None,
        }
    }

    #[test]
    fn admitted_execution_uses_unambiguous_http_headers_for_scope_and_transport() {
        let admit = |headers: Value| {
            let mut model = sample_resolved_active_model("model");
            model.response_scope_key = Some(ResponseScopeKey::for_model(
                &FernetTokenEncryptor::new("test-scope-secret").unwrap(),
                "model",
            ));
            model.request_headers = Some(headers.as_object().unwrap().clone());
            AdmittedModelExecution::from_offering(ResolvedModelOffering {
                offering_id: "offering".into(),
                model,
            })
        };

        let first = admit(serde_json::json!({
            "X-Tenant": "tenant-a", "Authorization": "Bearer custom"
        }))
        .unwrap();
        let same = admit(serde_json::json!({
            "authorization": "Bearer custom", "x-tenant": "tenant-a"
        }))
        .unwrap();
        assert_eq!(first.header_overrides, same.header_overrides);
        assert_eq!(first.response_scope, same.response_scope);
        assert_eq!(first.header_overrides["authorization"], "Bearer custom");
        assert_eq!(first.header_overrides["x-tenant"], "tenant-a");

        let changed = admit(serde_json::json!({
            "x-tenant": "tenant-b", "authorization": "Bearer custom"
        }))
        .unwrap();
        assert_ne!(first.response_scope, changed.response_scope);
        let with_metadata = admit(serde_json::json!({
            "__astra_connection_tokens": "metadata", "x-tenant": "tenant-a",
            "authorization": "Bearer custom"
        }))
        .unwrap();
        assert_eq!(first.response_scope, with_metadata.response_scope);
        assert_eq!(
            with_metadata.header_overrides["__astra_connection_tokens"],
            "metadata"
        );

        for invalid in [
            serde_json::json!({"X-Tenant":"a", "x-tenant":"b"}),
            serde_json::json!({"X-Tenant":"a", "x-tenant":"a"}),
            serde_json::json!({"bad name":"value"}),
            serde_json::json!({"Authorization":"sensitive-value\ninvalid"}),
            serde_json::json!({"x-tenant":42}),
            serde_json::json!({"__ASTRA_connection_tokens":"wire value"}),
        ] {
            let error = admit(invalid).unwrap_err();
            assert!(!error.contains("sensitive-value"));
        }
    }

    #[test]
    fn admitted_execution_carries_mode_independent_fixed_temperature() {
        let mut model = sample_resolved_active_model("fixed-temperature-model");
        model.fixed_temperature = Some(0.6);
        let execution = AdmittedModelExecution::from_offering(ResolvedModelOffering {
            offering_id: "fixed-temperature-offering".to_string(),
            model,
        })
        .expect("admitted execution");

        assert_eq!(execution.fixed_temperature, Some(0.6));
    }

    #[test]
    fn admitted_execution_identity_allows_material_rotation_but_not_model_drift() {
        let mut model = sample_resolved_active_model("selected-alias");
        model.wire_model_name = Some("upstream-model-a".to_string());
        let selected = AdmittedModelExecution::from_offering(ResolvedModelOffering {
            offering_id: "selected-offering".to_string(),
            model,
        })
        .expect("admitted execution");

        let refreshed_material = AdmittedModelExecution {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope: None,
            api_key: "rotated-secret".to_string(),
            base_url: "https://rotated-endpoint.example/v1".to_string(),
            context_window: Some(256_000),
            ..selected.clone()
        };
        assert!(selected.has_same_execution_identity(&refreshed_material));

        let changed_upstream = AdmittedModelExecution {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope: None,
            wire_model_name: Some("upstream-model-b".to_string()),
            ..selected.clone()
        };
        assert!(!selected.has_same_execution_identity(&changed_upstream));

        let changed_provider = AdmittedModelExecution {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope: None,
            provider: "anthropic".to_string(),
            ..selected.clone()
        };
        assert!(!selected.has_same_execution_identity(&changed_provider));

        let changed_source = AdmittedModelExecution {
            supports_image_input: false,
            usage_attestation: None,
            device_binding: None,
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope: None,
            source_identity: Some(ResolvedModelSourceIdentity {
                provider: "openai".to_string(),
                access_label: "Genesis".to_string(),
            }),
            ..selected.clone()
        };
        assert!(
            !selected.has_same_execution_identity(&changed_source),
            "Offering source identity must remain stable across refreshed admission"
        );
    }

    #[test]
    fn active_llm_model_resolution_cache_hits_until_ttl_then_expires() {
        let key = ActiveLlmModelCacheKey::new(&MatrixOneSettings::mock(), "capacity-mock");
        let model = sample_resolved_active_model("capacity-mock");
        let mut cache = ActiveLlmModelResolutionCache::default();
        let now = Instant::now();

        assert!(cache.get_fresh(&key, now).is_none());
        assert!(cache.get_stale(&key).is_none());
        cache.insert(
            key.clone(),
            ActiveLlmModelCacheEntry::new(&key, model.clone(), now),
        );

        assert_eq!(cache.get_fresh(&key, now).as_deref(), Some(&model));
        assert_eq!(
            cache
                .get_fresh(&key, now + ACTIVE_LLM_MODEL_RESOLUTION_CACHE_TTL)
                .as_deref(),
            Some(&model)
        );
        assert!(
            cache
                .get_fresh(
                    &key,
                    now + ACTIVE_LLM_MODEL_RESOLUTION_CACHE_TTL + Duration::from_millis(1),
                )
                .is_none()
        );
        assert_eq!(
            cache.get_stale(&key).as_deref(),
            Some(&model),
            "expired entries remain available for stale-if-DB-error fallback"
        );
    }

    #[test]
    fn model_cache_bounds_entries_and_bytes_and_releases_replaced_values() {
        for content_bytes in [0, 64 * 1024] {
            let mut cache = ActiveLlmModelResolutionCache::default();
            let settings = MatrixOneSettings::mock();
            let now = Instant::now();
            for index in 0..300 {
                let key = ActiveLlmModelCacheKey::new(&settings, &format!("model-{index}"));
                let mut model = sample_resolved_active_model(&format!("model-{index}"));
                model.api_key = "x".repeat(content_bytes);
                let entry =
                    ActiveLlmModelCacheEntry::new(&key, model, now + Duration::from_millis(index));
                assert!(entry.is_some());
                cache.insert(key, entry);
                assert!(cache.entries.len() <= ACTIVE_LLM_MODEL_CACHE_MAX_ENTRIES);
                assert!(
                    ACTIVE_LLM_MODEL_CACHE_CONTAINER_BYTES + cache.bytes
                        <= ACTIVE_LLM_MODEL_CACHE_MAX_BYTES
                );
            }
            assert!(
                cache
                    .get_stale(&ActiveLlmModelCacheKey::new(&settings, "model-0"))
                    .is_none()
            );
            let last = ActiveLlmModelCacheKey::new(&settings, "model-299");
            let borrowed = cache.get_stale(&last).unwrap();
            assert_eq!(borrowed.api_key.len(), content_bytes);
            if content_bytes == 0 {
                assert_eq!(cache.entries.len(), ACTIVE_LLM_MODEL_CACHE_MAX_ENTRIES);
            } else {
                assert!(cache.entries.len() < ACTIVE_LLM_MODEL_CACHE_MAX_ENTRIES);
            }
            let mut oversized = sample_resolved_active_model("updated");
            oversized.api_key = "x".repeat(ACTIVE_LLM_MODEL_CACHE_MAX_ENTRY_BYTES);
            let entry = ActiveLlmModelCacheEntry::new(&last, oversized, now);
            assert!(entry.is_none());
            cache.insert(last.clone(), entry);
            assert!(cache.get_stale(&last).is_none());
            assert_eq!(
                cache.bytes,
                cache
                    .entries
                    .values()
                    .map(|entry| entry.bytes)
                    .sum::<usize>()
            );
            // Exercise deletion churn and replacement against the actual map
            // allocation, including storage retained by clear(). Live-entry
            // byte sums alone cannot detect a too-small container allowance.
            for index in 300..4300 {
                let key = ActiveLlmModelCacheKey::new(&settings, &format!("model-{index}"));
                let model = sample_resolved_active_model("churn");
                cache.insert(
                    key.clone(),
                    ActiveLlmModelCacheEntry::new(&key, model.clone(), now),
                );
                cache.insert(key.clone(), ActiveLlmModelCacheEntry::new(&key, model, now));
                assert!(cache.entries.capacity() <= 4 * ACTIVE_LLM_MODEL_CACHE_MAX_ENTRIES);
                assert!(
                    cache.entries.capacity()
                        * (std::mem::size_of::<(ActiveLlmModelCacheKey, ActiveLlmModelCacheEntry)>(
                        ) + 64)
                        <= ACTIVE_LLM_MODEL_CACHE_CONTAINER_BYTES
                );
            }
            let retained_capacity = cache.entries.capacity();
            cache.clear();
            // capacity() also includes tombstone-dependent growth headroom.
            // After clear it reports the full retained allocation's capacity.
            assert!(cache.entries.capacity() >= retained_capacity);
            assert!(cache.entries.capacity() <= 896); // 1024 buckets at 7/8 load
            let retained_buckets = (cache.entries.capacity() * 8).div_ceil(7);
            assert!(
                retained_buckets
                    * (std::mem::size_of::<(ActiveLlmModelCacheKey, ActiveLlmModelCacheEntry)>()
                        + 1)
                    + 16
                    <= ACTIVE_LLM_MODEL_CACHE_CONTAINER_BYTES
            );
            assert!(cache.entries.is_empty());
            assert_eq!(cache.bytes, 0);
            assert_eq!(
                borrowed.model_name, "model-299",
                "clear cannot revoke a borrowed configuration"
            );
        }
    }

    #[test]
    fn model_cache_accounts_spare_capacity_json_containers_and_depth() {
        let key = ActiveLlmModelCacheKey::new(&MatrixOneSettings::mock(), "capacity");
        let mut model = sample_resolved_active_model("capacity");
        model.tags = Vec::with_capacity(
            ACTIVE_LLM_MODEL_CACHE_MAX_ENTRY_BYTES / std::mem::size_of::<String>() + 1,
        );
        assert!(ActiveLlmModelCacheEntry::new(&key, model, Instant::now()).is_none());

        let mut model = sample_resolved_active_model("capacity");
        model.api_key = String::with_capacity(ACTIVE_LLM_MODEL_CACHE_MAX_ENTRY_BYTES);
        assert!(ActiveLlmModelCacheEntry::new(&key, model, Instant::now()).is_none());

        let mut model = sample_resolved_active_model("capacity");
        model.request_headers = Some(Map::from_iter(
            (0..256).map(|i| (format!("header-{i}"), Value::Bool(true))),
        ));
        assert!(ActiveLlmModelCacheEntry::new(&key, model, Instant::now()).is_none());

        let mut model = sample_resolved_active_model("capacity");
        model.request_body_overrides = Some(Map::from_iter([(
            "array".into(),
            Value::Array(Vec::with_capacity(16384)),
        )]));
        assert!(ActiveLlmModelCacheEntry::new(&key, model, Instant::now()).is_none());

        let mut nested = Value::Null;
        for _ in 0..70 {
            nested = Value::Array(vec![nested]);
        }
        let mut model = sample_resolved_active_model("depth");
        model.request_body_overrides = Some(Map::from_iter([("nested".into(), nested)]));
        assert!(ActiveLlmModelCacheEntry::new(&key, model, Instant::now()).is_none());
    }

    #[tokio::test]
    async fn real_model_resolvers_hit_cache_while_their_fill_stripe_is_held() {
        let mut settings = MatrixOneSettings::mock();
        settings.database = format!("cache_hit_{}", Uuid::new_v4());
        let encryptor =
            FernetTokenEncryptor::new("cJ8pxr3t6iJmSYqe6wD7vu2rN_C3ovGUxkC5H3NXFNY=").unwrap();
        // An unopened pool on an unreachable port proves neither entrypoint
        // attempts database I/O for a hit; the held stripe catches a lock-first
        // regression in the actual resolvers rather than an emulated flow.
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .connect_lazy("mysql://test:test@127.0.0.1:1/cache_hit")
            .unwrap();
        for offering in [false, true] {
            let key = if offering {
                ActiveLlmModelCacheKey::for_offering_id(&settings, "cached-model")
            } else {
                ActiveLlmModelCacheKey::new(&settings, "cached-model")
            };
            active_llm_model_resolution_cache_store(
                key.clone(),
                sample_resolved_active_model("cached-model"),
            );
            let _guard = ACTIVE_LLM_MODEL_RESOLUTION_LOCKS.for_key(&key).lock().await;
            let model = tokio::time::timeout(Duration::from_secs(1), async {
                if offering {
                    resolve_active_llm_offering(&settings, &encryptor, "cached-model", Some(&pool))
                        .await
                        .unwrap()
                        .model
                } else {
                    resolve_active_llm_model(
                        &settings,
                        &encryptor,
                        Some("cached-model"),
                        Some(&pool),
                    )
                    .await
                    .unwrap()
                }
            })
            .await
            .expect("cached resolver must not wait for the held stripe");
            assert_eq!(model.model_name, "cached-model");
            assert_eq!(pool.size(), 0);
            active_llm_model_resolution_cache_remove(&key);
        }
        pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn model_cache_flights_coalesce_and_survive_cache_clear() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let cache = Arc::new(Mutex::new(ActiveLlmModelResolutionCache::default()));
        let flights = Arc::new(ActiveLlmModelResolutionFlights::default());
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let fills = Arc::new(AtomicUsize::new(0));
        let key = ActiveLlmModelCacheKey::new(&MatrixOneSettings::mock(), "shared-model");
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let (cache, flights, barrier, entered, release, fills, key) = (
                cache.clone(),
                flights.clone(),
                barrier.clone(),
                entered.clone(),
                release.clone(),
                fills.clone(),
                key.clone(),
            );
            tasks.push(tokio::spawn(async move {
                assert!(
                    cache
                        .lock()
                        .unwrap()
                        .get_fresh(&key, Instant::now())
                        .is_none()
                );
                barrier.wait().await;
                let _guard = flights.for_key(&key).lock().await;
                let cached = cache.lock().unwrap().get_fresh(&key, Instant::now());
                if let Some(model) = cached {
                    return model;
                }
                assert_eq!(fills.fetch_add(1, Ordering::SeqCst), 0);
                entered.notify_one();
                release.notified().await;
                let model = sample_resolved_active_model("shared-model");
                let entry = ActiveLlmModelCacheEntry::new(&key, model, Instant::now());
                let mut cache = cache.lock().unwrap();
                cache.insert(key.clone(), entry);
                cache.get_fresh(&key, Instant::now()).unwrap()
            }));
        }
        entered.notified().await;
        cache.lock().unwrap().clear();
        assert!(
            flights.for_key(&key).try_lock().is_err(),
            "clear must not create a second fill lock"
        );
        let other = flights
            .locks
            .iter()
            .find(|lock| !std::ptr::eq(*lock, flights.for_key(&key)))
            .unwrap();
        assert!(other.try_lock().is_ok(), "another stripe remains available");
        release.notify_one();
        for task in tasks {
            assert_eq!(task.await.unwrap().model_name, "shared-model");
        }
        assert_eq!(fills.load(Ordering::SeqCst), 1);
        let _guard = flights.for_key(&key).lock().await;
        assert!(
            cache
                .lock()
                .unwrap()
                .get_fresh(&key, Instant::now())
                .is_some(),
            "a hit does not acquire the fill lock"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn model_cache_flights_release_cancelled_waiters_and_holders() {
        let flights = Arc::new(ActiveLlmModelResolutionFlights::default());
        let key = ActiveLlmModelCacheKey::new(&MatrixOneSettings::mock(), "cancelled");
        let held = flights.for_key(&key).lock().await;
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (worker_flights, worker_key) = (flights.clone(), key.clone());
        let waiter = tokio::spawn(async move {
            let lock = worker_flights.for_key(&worker_key).lock();
            tokio::pin!(lock);
            let mut started = Some(started);
            let _guard = std::future::poll_fn(|cx| {
                let state = std::future::Future::poll(lock.as_mut(), cx);
                if state.is_pending()
                    && let Some(started) = started.take()
                {
                    started.send(()).unwrap();
                }
                state
            })
            .await;
        });
        waiting.await.unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        drop(held);
        assert!(flights.for_key(&key).try_lock().is_ok());

        let (started, holding) = tokio::sync::oneshot::channel();
        let (worker_flights, worker_key) = (flights.clone(), key.clone());
        let holder = tokio::spawn(async move {
            let _guard = worker_flights.for_key(&worker_key).lock().await;
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        holding.await.unwrap();
        holder.abort();
        assert!(holder.await.unwrap_err().is_cancelled());
        assert!(flights.for_key(&key).try_lock().is_ok());
    }

    #[test]
    fn deployment_batch_query_failure_evicts_only_attempted_offerings() {
        let settings = MatrixOneSettings::mock();
        let attempted = ActiveLlmModelCacheKey::for_offering_id(&settings, "attempted-model");
        let unrelated = ActiveLlmModelCacheKey::for_offering_id(&settings, "unrelated-model");
        active_llm_model_resolution_cache_store(
            attempted.clone(),
            sample_resolved_active_model("attempted-model"),
        );
        active_llm_model_resolution_cache_store(
            unrelated.clone(),
            sample_resolved_active_model("unrelated-model"),
        );

        let error = deployment_batch_query_error(
            &settings,
            &["attempted-model"],
            sqlx::Error::PoolTimedOut,
        );
        assert!(matches!(error, ModelOfferingResolutionError::Backend(_)));
        assert!(active_llm_model_resolution_cache_stale_lookup(&attempted).is_none());
        assert!(active_llm_model_resolution_cache_stale_lookup(&unrelated).is_some());
        active_llm_model_resolution_cache_remove(&unrelated);
    }

    #[test]
    fn active_llm_model_resolution_stale_fallback_only_allows_database_errors() {
        assert!(active_llm_model_resolution_error_allows_stale_cache(
            "DB query: error communicating with database: expected to read 4 bytes, got 0 bytes at EOF"
        ));
        assert!(active_llm_model_resolution_error_allows_stale_cache(
            "DB query: pool timed out while waiting for an open connection"
        ));
        assert!(!active_llm_model_resolution_error_allows_stale_cache(
            "Model `capacity-mock` is inactive"
        ));
        assert!(!active_llm_model_resolution_error_allows_stale_cache(
            "Model `unknown-model` is not configured on this server"
        ));
    }

    #[test]
    fn active_llm_model_resolution_cache_key_separates_database_and_model() {
        let mut astra = MatrixOneSettings::mock();
        astra.database = "astra".to_string();
        let mut staging = astra.clone();
        staging.database = "astra_staging".to_string();

        let astra_key = ActiveLlmModelCacheKey::new(&astra, "capacity-mock");
        let staging_key = ActiveLlmModelCacheKey::new(&staging, "capacity-mock");
        let other_model_key = ActiveLlmModelCacheKey::new(&astra, "other-model");

        assert_ne!(astra_key, staging_key);
        assert_ne!(astra_key, other_model_key);
    }

    #[test]
    fn normalize_model_selector_for_resolution_strips_supported_thinking_suffixes() {
        for suffix in ["on", "off"] {
            assert_eq!(
                normalize_model_selector_for_resolution(&format!("model(thinking:{suffix})")),
                "model"
            );
        }
        assert_eq!(
            normalize_model_selector_for_resolution("deepseek-v4-pro(thinking:high)"),
            "deepseek-v4-pro"
        );
        assert_eq!(
            normalize_model_selector_for_resolution("qwen-plus(thinking:budget:8000)"),
            "qwen-plus"
        );
        assert_eq!(
            normalize_model_selector_for_resolution("claude-opus(thinking)"),
            "claude-opus"
        );
    }

    #[test]
    fn normalize_model_selector_for_resolution_keeps_non_thinking_suffixes_verbatim() {
        assert_eq!(
            normalize_model_selector_for_resolution("deepseek-v4-pro(custom:foo)"),
            "deepseek-v4-pro(custom:foo)"
        );
        assert_eq!(
            normalize_model_selector_for_resolution("deepseek-v4-pro(thinking:budget)"),
            "deepseek-v4-pro(thinking:budget)"
        );
    }

    // -- rank_cheapest_index --

    fn entry(name: &str, completion: Option<f64>) -> (String, String) {
        let json = match completion {
            Some(c) => {
                format!(r#"{{"currency":"USD","unit":"per_token","prompt":0,"completion":{c}}}"#)
            }
            None => "{}".to_string(),
        };
        (name.to_string(), json)
    }

    #[test]
    fn rank_cheapest_picks_lowest_completion_price() {
        let entries = vec![
            entry("expensive", Some(0.06)),
            entry("cheapest", Some(0.001)),
            entry("middle", Some(0.015)),
        ];
        assert_eq!(rank_cheapest_index(&entries), 1);
    }

    #[test]
    fn rank_cheapest_breaks_ties_by_name_ascending() {
        let entries = vec![
            entry("zzz", Some(0.01)),
            entry("aaa", Some(0.01)),
            entry("mmm", Some(0.01)),
        ];
        assert_eq!(rank_cheapest_index(&entries), 1, "aaa comes first");
    }

    #[test]
    fn rank_cheapest_treats_missing_pricing_as_infinity() {
        let entries = vec![entry("no_pricing", None), entry("priced", Some(0.5))];
        assert_eq!(rank_cheapest_index(&entries), 1);
    }

    #[test]
    fn rank_cheapest_never_compares_unproven_or_cny_rates_as_usd() {
        let entries = vec![
            ("legacy".into(), r#"{"prompt":0,"completion":0}"#.into()),
            (
                "cny".into(),
                r#"{"currency":"CNY","unit":"per_token","prompt":0,"completion":0}"#.into(),
            ),
            entry("verified-usd", Some(0.5)),
        ];
        assert_eq!(rank_cheapest_index(&entries), 2);
    }

    #[test]
    fn rank_cheapest_accepts_explicit_zero() {
        let entries = vec![entry("zero_priced", Some(0.0)), entry("normal", Some(0.02))];
        assert_eq!(rank_cheapest_index(&entries), 0);
    }

    #[test]
    fn rank_cheapest_all_unpriced_falls_back_to_name_order() {
        let entries = vec![entry("zebra", None), entry("alpha", None)];
        assert_eq!(rank_cheapest_index(&entries), 1);
    }

    #[test]
    fn rank_cheapest_single_entry() {
        let entries = vec![entry("only", Some(0.003))];
        assert_eq!(rank_cheapest_index(&entries), 0);
    }

    // -- PricingData --

    #[test]
    fn inference_price_snapshot_survives_catalog_price_change_and_restore() {
        let mut model = sample_resolved_active_model("priced-model");
        model.price_snapshot = InferencePriceSnapshot::from_configured(
            r#"{"currency":"USD","unit":"per_token","prompt":0.000001,"completion":0.000002,"cache_read":0.0000001,"cache_write":0}"#,
            "2026-09-27 01:00:00.000000",
        );
        let admitted = AdmittedModelExecution::from_offering(ResolvedModelOffering {
            offering_id: "priced-offering".into(),
            model: model.clone(),
        })
        .unwrap();
        let retained = serde_json::to_string(admitted.price_snapshot.as_ref().unwrap()).unwrap();

        model.price_snapshot = InferencePriceSnapshot::from_configured(
            r#"{"currency":"USD","unit":"per_token","prompt":1,"completion":2}"#,
            "2026-09-27 02:00:00.000000",
        );
        let restored = InferencePriceSnapshot::from_stored(&retained).unwrap();
        assert_eq!(Some(&restored), admitted.price_snapshot.as_ref());
        assert_ne!(Some(&restored), model.price_snapshot.as_ref());
        let estimate = restored
            .estimated_cost_usd(Some(100), Some(20), Some(50), Some(0))
            .unwrap();
        assert!((estimate - 0.000145).abs() < 1e-12);
    }

    #[test]
    fn inference_price_snapshot_keeps_absent_rates_and_usage_unknown() {
        let snapshot = InferencePriceSnapshot::from_configured(
            r#"{"currency":"USD","unit":"per_token","prompt":0,"completion":0}"#,
            "2026-09-27",
        )
        .unwrap();
        assert_eq!(
            snapshot.estimated_cost_usd(Some(100), Some(20), Some(0), Some(0)),
            Some(0.0)
        );
        for counts in [
            [Some(100), Some(20), Some(1), Some(0)],
            [Some(100), Some(20), Some(0), Some(1)],
            [Some(100), None, Some(0), Some(0)],
            [Some(100), Some(20), None, Some(0)],
            [None, Some(20), Some(0), Some(0)],
        ] {
            assert_eq!(
                snapshot.estimated_cost_usd(counts[0], counts[1], counts[2], counts[3]),
                None
            );
        }
        assert!(InferencePriceSnapshot::from_configured("{}", "2026-09-27").is_none());
        let stored = serde_json::to_value(&snapshot).unwrap();
        for (field, value) in [
            ("currency", serde_json::json!("CNY")),
            ("unit", serde_json::json!("per_million_tokens")),
            ("calculation_version", serde_json::json!(2)),
            ("prompt", serde_json::json!(-1)),
            ("cache_read", serde_json::json!(-1)),
        ] {
            let mut invalid = stored.clone();
            invalid[field] = value;
            assert!(InferencePriceSnapshot::from_stored(&invalid.to_string()).is_none());
        }
    }

    #[test]
    fn pricing_data_serialization_roundtrip() {
        let p = PricingData {
            prompt: 0.000_003,
            completion: 0.000_015,
            cache_read: Some(0.000_000_3),
            cache_write: Some(0.000_003_75),
        };
        let json = serde_json::to_string(&p).unwrap();
        let restored: PricingData = serde_json::from_str(&json).unwrap();
        assert_eq!(restored, p);
    }

    #[test]
    fn pricing_data_default_is_zeroed() {
        let p = PricingData::default();
        assert_eq!(p.prompt, 0.0);
        assert_eq!(p.completion, 0.0);
        assert!(p.cache_read.is_none());
        assert!(p.cache_write.is_none());
    }

    #[test]
    fn pricing_data_missing_optional_fields() {
        let p: PricingData =
            serde_json::from_str(r#"{"prompt": 0.000003, "completion": 0.000015}"#).unwrap();
        assert_eq!(p.prompt, 0.000_003);
        assert!(p.cache_read.is_none());
        assert!(p.cache_write.is_none());
    }

    #[test]
    fn pricing_data_empty_json_uses_defaults() {
        let p: PricingData = serde_json::from_str("{}").unwrap();
        assert_eq!(p.prompt, 0.0);
        assert_eq!(p.completion, 0.0);
    }

    #[test]
    fn pricing_data_null_cache_fields() {
        let p: PricingData = serde_json::from_str(
            r#"{"prompt": 1.0, "completion": 2.0, "cache_read": null, "cache_write": null}"#,
        )
        .unwrap();
        assert!(p.cache_read.is_none());
        assert!(p.cache_write.is_none());
    }

    #[test]
    fn pricing_data_skip_serializing_none() {
        let p = PricingData {
            prompt: 1.0,
            completion: 2.0,
            cache_read: None,
            cache_write: None,
        };
        let json = serde_json::to_string(&p).unwrap();
        assert!(!json.contains("cache_read"));
        assert!(!json.contains("cache_write"));
    }

    #[test]
    fn pricing_data_rejects_negative_and_non_finite_rates() {
        let negative = PricingData {
            prompt: -0.001,
            completion: 0.002,
            cache_read: None,
            cache_write: None,
        };
        assert!(validate_pricing_data(&negative).is_err());

        let non_finite = PricingData {
            prompt: 0.001,
            completion: f64::INFINITY,
            cache_read: None,
            cache_write: None,
        };
        assert!(validate_pricing_data(&non_finite).is_err());
    }

    #[test]
    fn pricing_data_estimates_cost_in_usd_per_token() {
        let pricing = PricingData {
            prompt: 0.000_002,
            completion: 0.000_012,
            cache_read: Some(0.000_000_2),
            cache_write: Some(0.000_002_5),
        };

        let cost = pricing
            .estimated_cost_usd(1_000_000, 500_000, 100_000, 50_000)
            .expect("valid pricing");

        assert!((cost - 8.145).abs() < 1e-12);
    }

    #[test]
    fn pricing_data_requires_rates_for_cache_tokens_that_are_present() {
        let pricing = PricingData {
            prompt: 0.000_002,
            completion: 0.000_012,
            cache_read: None,
            cache_write: None,
        };

        assert_eq!(
            pricing.estimated_cost_usd(1_000_000, 500_000, 0, 0),
            Some(8.0)
        );
        assert_eq!(pricing.estimated_cost_usd(1_000_000, 500_000, 1, 0), None);
        assert_eq!(pricing.estimated_cost_usd(1_000_000, 500_000, 0, 1), None);
    }

    #[test]
    fn create_model_requires_explicit_positive_context_window() {
        let missing = require_create_context_window(None).expect_err("missing must fail");
        assert_eq!(missing.0, StatusCode::BAD_REQUEST);
        assert!(missing.1.0.detail.contains("context_window is required"));

        let zero = require_create_context_window(Some(0)).expect_err("zero must fail");
        assert_eq!(zero.0, StatusCode::BAD_REQUEST);
        assert!(zero.1.0.detail.contains("positive token count"));

        assert_eq!(
            require_create_context_window(Some(1_000_000)).unwrap(),
            1_000_000
        );
    }

    #[test]
    fn update_model_rejects_non_positive_context_window() {
        assert!(validate_update_context_window(None).is_ok());
        let negative = validate_update_context_window(Some(-1)).expect_err("negative must fail");
        assert_eq!(negative.0, StatusCode::BAD_REQUEST);
        assert!(negative.1.0.detail.contains("positive token count"));
    }

    #[test]
    fn db_context_window_must_be_positive_before_runtime_resolution() {
        assert_eq!(
            model_context_window_from_db(1_000_000, "deepseek-v4-pro").unwrap(),
            1_000_000
        );
        let error = model_context_window_from_db(0, "broken-model")
            .expect_err("zero DB context window must fail loud");
        assert!(error.contains("broken-model"));
        assert!(error.contains("positive token count"));
    }

    // -- wire_model_name alias --

    #[test]
    fn resolved_upstream_name_prefers_wire_model_name_when_set() {
        let r = ResolvedActiveLlmModel {
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope_key: None,
            supported_reasoning_efforts: None,
            price_snapshot: None,
            model_name: "deepseek-v4-pro-anthropic".into(),
            wire_model_name: Some("deepseek-v4-pro".into()),
            api_key: "k".into(),
            base_url: "https://api.deepseek.com/anthropic".into(),
            provider: "anthropic".into(),
            tags: vec![],
            request_body_overrides: None,
            fixed_temperature: None,
            thinking_protocol: None,
            prompt_cache_capability: None,
            thinking_capability: None,
            context_window: None,
            max_completion_tokens: None,
            request_headers: None,
        };
        assert_eq!(r.upstream_model_name(), "deepseek-v4-pro");
        // The local name is still reachable for routing / metrics.
        assert_eq!(r.model_name, "deepseek-v4-pro-anthropic");
    }

    #[test]
    fn resolved_upstream_name_falls_back_to_local_name_when_unset() {
        let r = ResolvedActiveLlmModel {
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope_key: None,
            supported_reasoning_efforts: None,
            price_snapshot: None,
            model_name: "claude-sonnet-4-6".into(),
            wire_model_name: None,
            api_key: "k".into(),
            base_url: "https://api.anthropic.com".into(),
            provider: "anthropic".into(),
            tags: vec![],
            request_body_overrides: None,
            fixed_temperature: None,
            thinking_protocol: None,
            prompt_cache_capability: None,
            thinking_capability: None,
            context_window: None,
            max_completion_tokens: None,
            request_headers: None,
        };
        assert_eq!(r.upstream_model_name(), "claude-sonnet-4-6");
    }

    #[test]
    fn quirks_wire_model_name_round_trips_through_json() {
        let q = QuirksData {
            wire_model_name: Some("deepseek-v4-pro".into()),
            probe_endpoint: None,
            probe_headers: None,
            request_headers: None,
            ..QuirksData::default()
        };
        let json = serde_json::to_string(&q).unwrap();
        assert!(json.contains("wire_model_name"));
        let back: QuirksData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.wire_model_name.as_deref(), Some("deepseek-v4-pro"));
    }

    #[test]
    fn quirks_request_body_overrides_round_trip_through_json() {
        let q = QuirksData {
            request_body_overrides: Some(Map::from_iter([(
                "context_management".into(),
                serde_json::json!({
                    "edits": [{"type": "clear_tool_uses_20250919", "trigger": {"type": "input_tokens", "value": 180_000}}],
                }),
            )])),
            ..QuirksData::default()
        };
        let json = serde_json::to_string(&q).unwrap();
        assert!(json.contains("request_body_overrides"));
        let back: QuirksData = serde_json::from_str(&json).unwrap();
        assert_eq!(
            back.request_body_overrides
                .as_ref()
                .and_then(|m| m.get("context_management")),
            q.request_body_overrides
                .as_ref()
                .and_then(|m| m.get("context_management"))
        );
    }

    #[test]
    fn quirks_prompt_cache_capability_round_trips_through_json() {
        let q = QuirksData {
            prompt_cache_capability: Some(PromptCacheCapabilityData {
                protocol: PromptCacheProtocolData::StrictHistoryMatch,
                volatile_placement: PromptCacheVolatilePlacementData::CurrentUserOnly,
                volatile_delivery: PromptCacheVolatileDeliveryData::RequiredOnly,
                reuse_scope: Some(PromptCacheReuseScopeData::ConversationTurns),
            }),
            ..QuirksData::default()
        };

        let json = serde_json::to_string(&q).unwrap();
        assert!(json.contains("prompt_cache_capability"));
        assert!(json.contains("strict_history_match"));
        assert!(json.contains("current_user_only"));
        assert!(json.contains("conversation_turns"));
        let restored: QuirksData = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.prompt_cache_capability, q.prompt_cache_capability);
    }

    #[test]
    fn quirks_prompt_cache_capability_rejects_non_canonical_variant_names() {
        let err = serde_json::from_str::<QuirksData>(
            r#"{
                "prompt_cache_capability": {
                    "protocol": "StrictHistoryMatch",
                    "volatile_placement": "CurrentUserOnly",
                    "reuse_scope": "IntraTurnRounds"
                }
            }"#,
        )
        .expect_err("prompt-cache enum values must use canonical snake_case");
        assert!(err.is_data(), "unexpected error shape: {err}");
    }

    #[test]
    fn quirks_wire_model_name_omitted_when_none() {
        // Unset optional transport aliases should not bloat quirks_json.
        let q = QuirksData::default();
        let json = serde_json::to_string(&q).unwrap();
        assert!(
            !json.contains("wire_model_name"),
            "unset wire_model_name must not appear in serialized quirks, got: {json}"
        );
    }

    // -- QuirksData --

    #[test]
    fn quirks_data_default_all_false() {
        let q = QuirksData::default();
        assert!(!q.preserve_reasoning_content);
        assert!(!q.no_parallel_tool_calls);
        assert!(!q.tool_choice_required);
        assert!(!q.strict_tool_call_ids);
        assert!(!q.no_system_message);
        assert!(!q.system_as_user_prefix);
        assert!(q.fixed_temperature.is_none());
        assert!(q.request_body_overrides.is_none());
    }

    #[test]
    fn quirks_data_empty_json_uses_defaults() {
        let q: QuirksData = serde_json::from_str("{}").unwrap();
        assert_eq!(q, QuirksData::default());
    }

    #[test]
    fn quirks_data_malformed_json_fails() {
        let result: Result<QuirksData, _> = serde_json::from_str("{not valid json}");
        assert!(result.is_err());
    }

    #[test]
    fn quirks_data_rejects_unknown_controls() {
        for field in ["fallback_chain", "unknown_future_field"] {
            let error = serde_json::from_value::<QuirksData>(serde_json::json!({(field): []}))
                .expect_err("unsupported controls must not appear to take effect");
            assert!(error.to_string().contains("unknown field"));
            assert!(error.to_string().contains(field));
        }
        let quirks: QuirksData = serde_json::from_value(serde_json::json!({
            "request_body_overrides": {"custom_provider_option": {"enabled": true}}
        }))
        .expect("explicit request body extension remains open");
        assert_eq!(
            quirks.request_body_overrides.unwrap()["custom_provider_option"]["enabled"],
            true
        );
    }

    #[test]
    fn quirks_data_wrong_type_for_bool_field_fails() {
        let result: Result<QuirksData, _> = serde_json::from_str(r#"{"no_system_message": "yes"}"#);
        assert!(result.is_err());
    }

    #[test]
    fn quirks_data_serialization_roundtrip() {
        let q = QuirksData {
            inference_protocol: None,
            responses_reasoning_history: None,
            supported_reasoning_efforts: None,
            fixed_temperature: Some(0.7),
            thinking_protocol: None,
            preserve_reasoning_content: true,
            no_parallel_tool_calls: true,
            tool_choice_required: false,
            strict_tool_call_ids: true,
            no_system_message: false,
            system_as_user_prefix: true,
            wire_model_name: Some("deepseek-v4-pro".into()),
            prompt_cache_capability: Some(PromptCacheCapabilityData {
                protocol: PromptCacheProtocolData::StrictHistoryMatch,
                volatile_placement: PromptCacheVolatilePlacementData::CurrentUserOnly,
                volatile_delivery: PromptCacheVolatileDeliveryData::RequiredOnly,
                reuse_scope: Some(PromptCacheReuseScopeData::IntraTurnRounds),
            }),
            request_body_overrides: Some(Map::from_iter([(
                "context_management".into(),
                serde_json::json!({"edits": [{"type": "clear_tool_uses_20250919"}]}),
            )])),
            probe_endpoint: None,
            probe_headers: None,
            request_headers: None,
        };
        let json = serde_json::to_string(&q).unwrap();
        let restored: QuirksData = serde_json::from_str(&json).unwrap();
        assert_eq!(restored, q);
    }

    #[test]
    fn prompt_cache_reuse_scope_supports_intra_turn_fallback() {
        assert!(
            PromptCacheReuseScopeData::ConversationTurns
                .supports(PromptCacheReuseScopeData::IntraTurnRounds)
        );
        assert!(
            !PromptCacheReuseScopeData::IntraTurnRounds
                .supports(PromptCacheReuseScopeData::ConversationTurns)
        );
    }

    #[test]
    fn prompt_cache_capability_from_models_yaml_reads_top_level_and_walks_ancestors() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let nested = repo.join("rust").join("crates").join("astra-cli");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(
            repo.join(".models.yaml"),
            r#"
- name: kimi-k2.6
  prompt_cache_capability:
    protocol: openai_auto_prefix
    volatile_placement: tail_suffix
    volatile_delivery: required_only
    reuse_scope: intra_turn_rounds
- name: deepseek-v4-flash
  quirks:
    prompt_cache_capability:
      protocol: strict_history_match
      volatile_placement: current_user_only
"#,
        )
        .unwrap();

        assert_eq!(
            prompt_cache_capability_from_models_yaml("kimi-k2.6", Some(&nested)),
            Some(PromptCacheCapabilityData {
                protocol: PromptCacheProtocolData::OpenAiAutoPrefix,
                volatile_placement: PromptCacheVolatilePlacementData::TailSuffix,
                volatile_delivery: PromptCacheVolatileDeliveryData::RequiredOnly,
                reuse_scope: Some(PromptCacheReuseScopeData::IntraTurnRounds),
            })
        );
        assert_eq!(
            prompt_cache_capability_from_models_yaml("deepseek-v4-flash", Some(&nested)),
            Some(PromptCacheCapabilityData {
                protocol: PromptCacheProtocolData::StrictHistoryMatch,
                volatile_placement: PromptCacheVolatilePlacementData::CurrentUserOnly,
                // This fixture intentionally omits the delivery axis. The
                // pre-axis schema delivered all volatile context; placement
                // must never be used to guess a different behavior.
                volatile_delivery: PromptCacheVolatileDeliveryData::All,
                reuse_scope: None,
            })
        );
        assert_eq!(
            prompt_cache_capability_from_models_yaml("missing", Some(&nested)),
            None
        );
    }

    #[test]
    fn prompt_cache_legacy_delivery_defaults_to_pre_axis_all_without_shape_inference() {
        let strict: PromptCacheCapabilityData = serde_json::from_value(serde_json::json!({
            "protocol": "strict_history_match",
            "volatile_placement": "current_user_only",
        }))
        .unwrap();
        assert_eq!(
            strict.volatile_delivery,
            PromptCacheVolatileDeliveryData::All
        );

        let prefix: PromptCacheCapabilityData = serde_json::from_value(serde_json::json!({
            "protocol": "openai_auto_prefix",
            "volatile_placement": "tail_suffix",
        }))
        .unwrap();
        assert_eq!(
            prefix.volatile_delivery,
            PromptCacheVolatileDeliveryData::All
        );
    }

    #[test]
    fn prompt_cache_serialization_never_recreates_legacy_delivery_ambiguity() {
        let capability = PromptCacheCapabilityData {
            protocol: PromptCacheProtocolData::StrictHistoryMatch,
            volatile_placement: PromptCacheVolatilePlacementData::CurrentUserOnly,
            volatile_delivery: PromptCacheVolatileDeliveryData::All,
            reuse_scope: None,
        };

        let encoded = serde_json::to_value(capability).unwrap();
        assert_eq!(
            encoded["schema_version"],
            PROMPT_CACHE_CAPABILITY_SCHEMA_VERSION
        );
        assert_eq!(encoded["volatile_delivery"], "all");
        assert_eq!(
            serde_json::from_value::<PromptCacheCapabilityData>(encoded).unwrap(),
            capability
        );
    }

    #[test]
    fn tail_after_user_requires_prefix_protocol_and_preserves_all_delivery() {
        let value = serde_json::json!({
            "schema_version": 2,
            "protocol": "openai_auto_prefix",
            "volatile_placement": "tail_after_user",
            "volatile_delivery": "all",
            "reuse_scope": "conversation_turns"
        });
        let capability: PromptCacheCapabilityData = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(capability).unwrap(), value);
        let mut invalid = value;
        invalid["protocol"] = serde_json::json!("marker_explicit");
        assert!(serde_json::from_value::<PromptCacheCapabilityData>(invalid).is_err());
        let invalid_capability = PromptCacheCapabilityData {
            protocol: PromptCacheProtocolData::MarkerExplicit,
            ..capability
        };
        assert!(serde_json::to_value(invalid_capability).is_err());
    }

    #[test]
    fn versioned_prompt_cache_capability_requires_explicit_delivery() {
        let error = serde_json::from_value::<PromptCacheCapabilityData>(serde_json::json!({
            "schema_version": PROMPT_CACHE_CAPABILITY_SCHEMA_VERSION,
            "protocol": "strict_history_match",
            "volatile_placement": "current_user_only",
        }))
        .unwrap_err();

        assert!(error.to_string().contains("volatile_delivery"));
    }

    #[test]
    fn append_only_prompt_cache_capability_keeps_delivery_independent() {
        for protocol in ["openai_auto_prefix", "strict_history_match"] {
            for delivery in ["all", "required_only"] {
                let value = serde_json::json!({
                    "schema_version": PROMPT_CACHE_CAPABILITY_SCHEMA_VERSION,
                    "protocol": protocol, "volatile_placement": "append_only_user_tail",
                    "volatile_delivery": delivery,
                });
                let capability =
                    serde_json::from_value::<PromptCacheCapabilityData>(value.clone()).unwrap();
                assert_eq!(serde_json::to_value(capability).unwrap(), value);
            }
        }
        for protocol in ["marker_explicit", "bedrock_cache_point", "none"] {
            assert!(serde_json::from_value::<PromptCacheCapabilityData>(serde_json::json!({
                "protocol":protocol, "volatile_placement":"append_only_user_tail", "volatile_delivery":"all"
            })).is_err());
        }
    }

    // -- ModelListItemResponse / conversions --

    #[test]
    fn model_list_item_to_response_preserves_fields() {
        let configured_price = catalog_pricing_from_stored(
            r#"{"currency":"USD","unit":"per_token","prompt":0.000001,"completion":0.000002}"#,
            "2026-09-23 12:00:00.000000",
        )
        .expect("explicit configured USD price");
        let item = ModelListItem {
            supports_image_input: false,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            offering_id: "m1".into(),
            access_id: "self-hosted".into(),
            access_kind: ModelAccessKind::SelfHosted,
            access_label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            name: "gpt-4o".into(),
            provider: "openai".into(),
            description: Some("fast".into()),
            is_active: true,
            context_window: 128000,
            max_completion_tokens: Some(16384),
            architecture: Some("transformer".into()),
            thinking_capability: Some(ThinkingCapability::Both),
            pricing: Some(configured_price),
        };
        let resp = ModelListItemResponse::from(item.clone());
        assert_eq!(resp.offering_id, item.offering_id);
        assert_eq!(resp.access_id, "self-hosted");
        assert_eq!(resp.execution_placement, ModelExecutionPlacement::Server);
        assert_eq!(resp.name, item.name);
        assert_eq!(resp.context_window, 128000);
        assert_eq!(resp.thinking_capability, Some(ThinkingCapability::Both));
        assert_eq!(resp.pricing, item.pricing);
        let json = serde_json::to_value(&resp).unwrap();
        assert_eq!(json["pricing"]["currency"], "USD");
        assert_eq!(json["pricing"]["cache_read"], Value::Null);
        assert!(json.get("api_key").is_none());
    }

    #[test]
    fn model_list_item_with_none_optionals() {
        let item = ModelListItem {
            supports_image_input: false,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            offering_id: "m2".into(),
            access_id: "self-hosted".into(),
            access_kind: ModelAccessKind::SelfHosted,
            access_label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            name: "test".into(),
            provider: "local".into(),
            description: None,
            is_active: false,
            context_window: 4096,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };
        let resp = ModelListItemResponse::from(item);
        assert!(resp.description.is_none());
        assert!(resp.max_completion_tokens.is_none());
        assert!(resp.architecture.is_none());
        assert!(resp.thinking_capability.is_none());
        assert_eq!(serde_json::to_value(&resp).unwrap()["pricing"], Value::Null);
    }

    #[test]
    fn model_access_projection_reports_effective_offerings_and_recovery() {
        let declared = DeclaredModelAccess {
            id: "self-hosted".into(),
            kind: ModelAccessKind::SelfHosted,
            label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            availability: ModelAccessAvailability::Ready,
        };
        let offering = ModelListItemResponse::from(ModelListItem {
            supports_image_input: false,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            offering_id: "offer-1".into(),
            access_id: declared.id.clone(),
            access_kind: declared.kind,
            access_label: declared.label.clone(),
            execution_placement: declared.execution_placement,
            name: "Model One".into(),
            provider: "openai".into(),
            description: None,
            is_active: true,
            context_window: 128_000,
            max_completion_tokens: Some(8_192),
            architecture: None,
            thinking_capability: None,
            pricing: None,
        });

        let ready = project_model_access(
            vec![declared.clone()],
            vec![offering],
            "2026-07-20T00:00:00Z".into(),
        )
        .expect("ready projection");
        assert_eq!(ready.accesses.len(), 1);
        assert_eq!(ready.accesses[0].status, ModelAccessStatus::Ready);
        assert_eq!(ready.accesses[0].reason, None);
        assert!(ready.accesses[0].usable);
        assert_eq!(ready.accesses[0].retry_after_seconds, None);
        assert_eq!(ready.accesses[0].available_model_count, 1);
        assert!(ready.accesses[0].actions.is_empty());
        assert_eq!(ready.offerings[0].offering_id, "offer-1");
        assert_eq!(ready.default_offering_id.as_deref(), Some("offer-1"));
        assert!(ready.catalog_revision.starts_with("sha256:"));

        let same_catalog_later = project_model_access(
            vec![declared.clone()],
            ready.offerings.clone(),
            "2026-07-20T01:00:00Z".into(),
        )
        .expect("same catalog at a later observation time");
        assert_eq!(same_catalog_later.catalog_revision, ready.catalog_revision);
        assert_ne!(same_catalog_later.observed_at, ready.observed_at);

        let action_required =
            project_model_access(vec![declared], Vec::new(), "2026-07-20T00:00:01Z".into())
                .expect("action-required projection");
        assert_eq!(
            action_required.accesses[0].status,
            ModelAccessStatus::ActionRequired
        );
        assert_eq!(
            action_required.accesses[0].reason,
            Some(ModelAccessReason::NoEligibleOfferings)
        );
        assert!(!action_required.accesses[0].usable);
        assert_eq!(
            action_required.accesses[0].actions,
            vec![ModelAccessAction::ContactAdministrator]
        );
        assert!(action_required.default_offering_id.is_none());
        assert_ne!(action_required.catalog_revision, ready.catalog_revision);

        let device = project_model_access(
            vec![DeclaredModelAccess {
                id: "this-device".into(),
                kind: ModelAccessKind::ThisDevice,
                label: "This device".into(),
                execution_placement: ModelExecutionPlacement::Edge,
                availability: ModelAccessAvailability::Ready,
            }],
            Vec::new(),
            "2026-07-20T00:00:02Z".into(),
        )
        .expect("device without models is repairable configuration state");
        assert_eq!(
            device.accesses[0].actions,
            vec![ModelAccessAction::ConfigureDeviceModels]
        );
    }

    #[test]
    fn model_access_projection_preserves_typed_recovery_without_fake_offerings() {
        let access = |availability| DeclaredModelAccess {
            id: "access-1".into(),
            kind: ModelAccessKind::AstraCloud,
            label: "Astra Cloud".into(),
            execution_placement: ModelExecutionPlacement::Server,
            availability,
        };

        for (availability, status, reason, action, retry_after_seconds) in [
            (
                ModelAccessAvailability::SettingUp {
                    reason: ModelAccessReason::Provisioning,
                },
                ModelAccessStatus::SettingUp,
                ModelAccessReason::Provisioning,
                None,
                None,
            ),
            (
                ModelAccessAvailability::ActionRequired {
                    reason: ModelAccessReason::ReauthenticationRequired,
                },
                ModelAccessStatus::ActionRequired,
                ModelAccessReason::ReauthenticationRequired,
                Some(ModelAccessAction::Reauthenticate),
                None,
            ),
            (
                ModelAccessAvailability::ActionRequired {
                    reason: ModelAccessReason::BillingActionRequired,
                },
                ModelAccessStatus::ActionRequired,
                ModelAccessReason::BillingActionRequired,
                Some(ModelAccessAction::ManageBilling),
                None,
            ),
            (
                ModelAccessAvailability::Unavailable {
                    reason: ModelAccessReason::ConnectionUnavailable,
                    retry_after_seconds: Some(30),
                },
                ModelAccessStatus::Unavailable,
                ModelAccessReason::ConnectionUnavailable,
                Some(ModelAccessAction::Retry),
                Some(30),
            ),
            (
                ModelAccessAvailability::Disabled {
                    reason: ModelAccessReason::PolicyDisabled,
                },
                ModelAccessStatus::Disabled,
                ModelAccessReason::PolicyDisabled,
                Some(ModelAccessAction::ContactAdministrator),
                None,
            ),
        ] {
            let projection = project_model_access(
                vec![access(availability)],
                Vec::new(),
                "2026-07-20T00:00:00Z".into(),
            )
            .expect("valid source state");
            let projected = &projection.accesses[0];
            assert_eq!(projected.status, status);
            assert_eq!(projected.reason, Some(reason));
            assert!(!projected.usable);
            assert_eq!(projected.actions.first().copied(), action);
            assert_eq!(projected.retry_after_seconds, retry_after_seconds);
            assert!(projection.offerings.is_empty());
            assert!(projection.default_offering_id.is_none());
        }
    }

    #[test]
    fn model_access_projection_rejects_non_usable_source_with_effective_offering() {
        let declared = DeclaredModelAccess {
            id: "self-hosted".into(),
            kind: ModelAccessKind::SelfHosted,
            label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            availability: ModelAccessAvailability::Disabled {
                reason: ModelAccessReason::PolicyDisabled,
            },
        };
        let offering = ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: "offer-1".into(),
            access_id: declared.id.clone(),
            access_kind: declared.kind,
            access_label: declared.label.clone(),
            execution_placement: declared.execution_placement,
            name: "Model One".into(),
            provider: "openai".into(),
            description: None,
            is_active: true,
            context_window: 8_192,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };

        let error = project_model_access(
            vec![declared],
            vec![offering],
            "2026-07-20T00:00:00Z".into(),
        )
        .expect_err("disabled access cannot expose a selectable Offering");
        assert_eq!(error.kind, crate::service_error::ServiceErrorKind::Conflict);
    }

    #[test]
    fn model_access_projection_has_order_independent_default_and_revision() {
        let declared = DeclaredModelAccess {
            id: "self-hosted".into(),
            kind: ModelAccessKind::SelfHosted,
            label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            availability: ModelAccessAvailability::Ready,
        };
        let offering = |id: &str, name: &str| ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: id.into(),
            access_id: declared.id.clone(),
            access_kind: declared.kind,
            access_label: declared.label.clone(),
            execution_placement: declared.execution_placement,
            name: name.into(),
            provider: "openai".into(),
            description: None,
            is_active: true,
            context_window: 8_192,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };
        let alpha = offering("offer-alpha", "Alpha");
        let beta = offering("offer-beta", "Beta");

        let forward = project_model_access(
            vec![declared.clone()],
            vec![alpha.clone(), beta.clone()],
            "2026-07-20T00:00:00Z".into(),
        )
        .expect("forward catalog");
        let reverse = project_model_access(
            vec![declared],
            vec![beta, alpha],
            "2026-07-20T00:00:01Z".into(),
        )
        .expect("reverse catalog");

        assert_eq!(forward.default_offering_id.as_deref(), Some("offer-alpha"));
        assert_eq!(reverse.default_offering_id, forward.default_offering_id);
        assert_eq!(reverse.catalog_revision, forward.catalog_revision);
        assert_eq!(reverse.offerings, forward.offerings);
    }

    #[test]
    fn paged_model_access_preserves_canonical_seek_order() {
        let declared = DeclaredModelAccess {
            id: "self-hosted".into(),
            kind: ModelAccessKind::SelfHosted,
            label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            availability: ModelAccessAvailability::Ready,
        };
        let offering = |id: &str, provider: &str, name: &str| ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: id.into(),
            access_id: declared.id.clone(),
            access_kind: declared.kind,
            access_label: declared.label.clone(),
            execution_placement: declared.execution_placement,
            name: name.into(),
            provider: provider.into(),
            description: None,
            is_active: true,
            context_window: 8_192,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };

        let projection = project_model_access_page(
            vec![declared.clone()],
            vec![
                offering("offer-z", "z-provider", "Alpha"),
                offering("offer-a", "a-provider", "Zulu"),
            ],
            Some(2),
            "2026-08-12T00:00:00Z".into(),
        )
        .expect("paged projection");

        assert_eq!(
            projection
                .offerings
                .iter()
                .map(|offering| offering.offering_id.as_str())
                .collect::<Vec<_>>(),
            vec!["offer-a", "offer-z"]
        );
    }

    #[test]
    fn paged_model_access_reports_counts_per_access_from_complete_catalog() {
        let self_hosted = DeclaredModelAccess {
            id: "self-hosted".into(),
            kind: ModelAccessKind::SelfHosted,
            label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            availability: ModelAccessAvailability::Ready,
        };
        let cloud_byok = DeclaredModelAccess {
            id: "cloud-byok".into(),
            kind: ModelAccessKind::CloudByok,
            label: "Cloud BYOK".into(),
            execution_placement: ModelExecutionPlacement::Server,
            availability: ModelAccessAvailability::Ready,
        };
        let byok_offering = ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: "byok-1".into(),
            access_id: cloud_byok.id.clone(),
            access_kind: cloud_byok.kind,
            access_label: cloud_byok.label.clone(),
            execution_placement: cloud_byok.execution_placement,
            name: "deepseek-real".into(),
            provider: "deepseek".into(),
            description: None,
            is_active: true,
            context_window: 128_000,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };

        let projection = project_model_access_page_with_default_catalog(
            vec![self_hosted, cloud_byok],
            vec![byok_offering.clone()],
            Some(1),
            &[byok_offering],
            None,
            "2026-09-07T00:00:00Z".into(),
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .expect("mixed access projection");

        let counts = projection
            .accesses
            .iter()
            .map(|access| (access.id.as_str(), access.available_model_count))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(counts.get("self-hosted"), Some(&0));
        assert_eq!(counts.get("cloud-byok"), Some(&1));
    }

    #[test]
    fn model_access_projection_honors_provider_default_offering() {
        let declared = DeclaredModelAccess {
            id: "this-device".into(),
            kind: ModelAccessKind::ThisDevice,
            label: "This device".into(),
            execution_placement: ModelExecutionPlacement::Edge,
            availability: ModelAccessAvailability::Ready,
        };
        let offering = |id: &str, name: &str| ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: id.into(),
            access_id: declared.id.clone(),
            access_kind: declared.kind,
            access_label: declared.label.clone(),
            execution_placement: declared.execution_placement,
            name: name.into(),
            provider: "external".into(),
            description: None,
            is_active: true,
            context_window: 8_192,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };
        let alpha = offering("offer-alpha", "Alpha");
        let beta = offering("offer-beta", "Beta");

        let projection = project_model_access_with_default(
            vec![declared],
            vec![alpha, beta],
            Some(ModelDefaultCandidate {
                offering_id: "offer-beta".into(),
                source: ModelDefaultSource::ExternalProvider,
                scope: ModelDefaultScope::EffectiveCatalog,
            }),
            "2026-07-20T00:00:00Z".into(),
        )
        .expect("provider default in catalog");

        assert_eq!(
            projection.default_offering_id.as_deref(),
            Some("offer-beta")
        );
    }

    #[test]
    fn model_access_projection_marks_missing_provider_default_without_hiding_offerings() {
        let declared = DeclaredModelAccess {
            id: "this-device".into(),
            kind: ModelAccessKind::ThisDevice,
            label: "This device".into(),
            execution_placement: ModelExecutionPlacement::Edge,
            availability: ModelAccessAvailability::Ready,
        };
        let offering = ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: "offer-alpha".into(),
            access_id: declared.id.clone(),
            access_kind: declared.kind,
            access_label: declared.label.clone(),
            execution_placement: declared.execution_placement,
            name: "Alpha".into(),
            provider: "external".into(),
            description: None,
            is_active: true,
            context_window: 8_192,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };
        let projection = project_model_access_with_default(
            vec![declared],
            vec![offering],
            Some(ModelDefaultCandidate {
                offering_id: "offer-missing".into(),
                source: ModelDefaultSource::ExternalProvider,
                scope: ModelDefaultScope::EffectiveCatalog,
            }),
            "2026-07-20T00:00:00Z".into(),
        )
        .expect("invalid default does not invalidate otherwise authorized offerings");

        assert_eq!(projection.offerings.len(), 1);
        assert!(projection.default_offering_id.is_none());
        assert!(matches!(
            projection.default_resolution,
            Some(ModelDefaultResolution::Invalid {
                reason: ModelDefaultInvalidReason::NotEffectiveOffering,
                ..
            })
        ));
    }

    #[test]
    fn model_access_projection_hides_invalid_provider_default_identity() {
        let declared = DeclaredModelAccess {
            id: "this-device".into(),
            kind: ModelAccessKind::ThisDevice,
            label: "This device".into(),
            execution_placement: ModelExecutionPlacement::Edge,
            availability: ModelAccessAvailability::Ready,
        };
        let offering = ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: "offer-alpha".into(),
            access_id: declared.id.clone(),
            access_kind: declared.kind,
            access_label: declared.label.clone(),
            execution_placement: declared.execution_placement,
            name: "Alpha".into(),
            provider: "external".into(),
            description: None,
            is_active: true,
            context_window: 8_192,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        };
        let invalid_id = "not-a-valid\noffering-id";
        let projection = project_model_access_with_default(
            vec![declared],
            vec![offering],
            Some(ModelDefaultCandidate {
                offering_id: invalid_id.into(),
                source: ModelDefaultSource::ExternalProvider,
                scope: ModelDefaultScope::EffectiveCatalog,
            }),
            "2026-08-10T00:00:00Z".into(),
        )
        .expect("invalid default does not invalidate otherwise authorized offerings");

        assert_eq!(projection.offerings.len(), 1);
        assert!(projection.default_offering_id.is_none());
        assert!(matches!(
            projection.default_resolution,
            Some(ModelDefaultResolution::Invalid {
                reason: ModelDefaultInvalidReason::InvalidOfferingId,
            })
        ));
        let encoded = serde_json::to_string(&projection).expect("projection serializes");
        assert!(!encoded.contains("not-a-valid"));
    }

    #[test]
    fn model_access_projection_rejects_offering_scope_drift() {
        let error = project_model_access(
            vec![DeclaredModelAccess {
                id: "self-hosted".into(),
                kind: ModelAccessKind::SelfHosted,
                label: "Self-hosted".into(),
                execution_placement: ModelExecutionPlacement::Server,
                availability: ModelAccessAvailability::Ready,
            }],
            vec![ModelListItemResponse {
                supported_reasoning_efforts: None,
                thinking_protocol: None,
                supports_image_input: false,
                offering_id: "offer-1".into(),
                access_id: "self-hosted".into(),
                access_kind: ModelAccessKind::ThisDevice,
                access_label: "This device".into(),
                execution_placement: ModelExecutionPlacement::Edge,
                name: "Drifted".into(),
                provider: "openai".into(),
                description: None,
                is_active: true,
                context_window: 8_192,
                max_completion_tokens: None,
                architecture: None,
                thinking_capability: None,
                pricing: None,
            }],
            "2026-07-20T00:00:00Z".into(),
        )
        .expect_err("Offering cannot redefine its access boundary");

        assert_eq!(error.kind, crate::service_error::ServiceErrorKind::Conflict);
    }

    /// DTO conversion preserves capability and diagnostics from a bound observation.
    #[test]
    fn model_response_includes_thinking_probe_when_probed() {
        let record = ModelRecord {
            model_id: "m-probe".into(),
            name: "test-model".into(),
            provider: "openai".into(),
            base_url: Some("https://api.openai.com".into()),
            description: None,
            is_active: true,
            context_window: 128000,
            max_completion_tokens: Some(16384),
            input_modalities: vec!["text".into()],
            output_modalities: vec!["text".into()],
            supported_parameters: vec![],
            pricing: PricingData::default(),
            architecture: None,
            tags: vec![],
            quirks: QuirksData::default(),
            connectivity: None,
            thinking_capability: Some(ThinkingCapability::Both),
            thinking_probe: Some(ThinkingProbeResult {
                capability: ThinkingCapability::Both,
                error: None,
            }),
        };
        let resp = ModelResponse::from(record);
        assert_eq!(resp.thinking_capability, Some(ThinkingCapability::Both));
        let probe = resp
            .thinking_probe
            .expect("thinking_probe must be Some after probe");
        assert_eq!(probe.capability, ThinkingCapability::Both);
        assert!(probe.error.is_none());
    }

    /// DTO conversion preserves the observation's diagnostic error.
    #[test]
    fn model_response_includes_thinking_probe_error() {
        let record = ModelRecord {
            model_id: "m-err".into(),
            name: "err-model".into(),
            provider: "openai".into(),
            base_url: None,
            description: None,
            is_active: true,
            context_window: 4096,
            max_completion_tokens: None,
            input_modalities: vec!["text".into()],
            output_modalities: vec!["text".into()],
            supported_parameters: vec![],
            pricing: PricingData::default(),
            architecture: None,
            tags: vec![],
            quirks: QuirksData::default(),
            connectivity: None,
            thinking_capability: Some(ThinkingCapability::None),
            thinking_probe: Some(ThinkingProbeResult {
                capability: ThinkingCapability::None,
                error: Some("connection refused".into()),
            }),
        };
        let resp = ModelResponse::from(record);
        let probe = resp
            .thinking_probe
            .expect("thinking_probe must be Some even on error");
        assert_eq!(probe.capability, ThinkingCapability::None);
        assert_eq!(probe.error.as_deref(), Some("connection refused"));
    }

    /// An inconclusive bound observation has an error without a known capability.
    #[test]
    fn model_response_preserves_inconclusive_observation() {
        let record = ModelRecord {
            model_id: "m-orphan".into(),
            name: "orphan-err".into(),
            provider: "openai".into(),
            base_url: None,
            description: None,
            is_active: true,
            context_window: 4096,
            max_completion_tokens: None,
            input_modalities: vec!["text".into()],
            output_modalities: vec!["text".into()],
            supported_parameters: vec![],
            pricing: PricingData::default(),
            architecture: None,
            tags: vec![],
            quirks: QuirksData::default(),
            connectivity: None,
            // The bound observation did not establish a capability.
            thinking_capability: None,
            // Its error still belongs in the response.
            thinking_probe: Some(ThinkingProbeResult {
                capability: ThinkingCapability::None,
                error: Some("connection timeout".into()),
            }),
        };
        let resp = ModelResponse::from(record);
        let probe = resp
            .thinking_probe
            .expect("inconclusive observation must be surfaced");
        assert_eq!(probe.capability, ThinkingCapability::None);
        assert_eq!(probe.error.as_deref(), Some("connection timeout"));
    }

    /// A model without an observation has no probe diagnostics.
    #[test]
    fn model_response_no_probe_when_unprobed() {
        let record = ModelRecord {
            model_id: "m-none".into(),
            name: "unprobed".into(),
            provider: "local".into(),
            base_url: None,
            description: None,
            is_active: true,
            context_window: 4096,
            max_completion_tokens: None,
            input_modalities: vec!["text".into()],
            output_modalities: vec!["text".into()],
            supported_parameters: vec![],
            pricing: PricingData::default(),
            architecture: None,
            tags: vec![],
            quirks: QuirksData::default(),
            connectivity: None,
            thinking_capability: None,
            thinking_probe: None,
        };
        let resp = ModelResponse::from(record);
        assert!(resp.thinking_capability.is_none());
        assert!(resp.thinking_probe.is_none());
    }

    /// JSON serialization must omit `thinking_probe` when null (skip_serializing_if).
    #[test]
    fn model_response_json_omits_thinking_probe_when_none() {
        let record = ModelRecord {
            model_id: "m-json".into(),
            name: "json-test".into(),
            provider: "openai".into(),
            base_url: None,
            description: None,
            is_active: true,
            context_window: 128000,
            max_completion_tokens: None,
            input_modalities: vec!["text".into()],
            output_modalities: vec!["text".into()],
            supported_parameters: vec![],
            pricing: PricingData::default(),
            architecture: None,
            tags: vec![],
            quirks: QuirksData::default(),
            connectivity: None,
            thinking_capability: None,
            thinking_probe: None,
        };
        let resp = ModelResponse::from(record);
        let v = serde_json::to_value(&resp).expect("serialize");
        assert!(
            v.get("thinking_probe").is_none(),
            "thinking_probe should be omitted from JSON when None"
        );
    }

    /// JSON serialization includes `thinking_probe` when present.
    #[test]
    fn model_response_json_includes_thinking_probe_when_present() {
        let record = ModelRecord {
            model_id: "m-json2".into(),
            name: "json-test2".into(),
            provider: "openai".into(),
            base_url: None,
            description: None,
            is_active: true,
            context_window: 128000,
            max_completion_tokens: None,
            input_modalities: vec!["text".into()],
            output_modalities: vec!["text".into()],
            supported_parameters: vec![],
            pricing: PricingData::default(),
            architecture: None,
            tags: vec![],
            quirks: QuirksData::default(),
            connectivity: None,
            thinking_capability: Some(ThinkingCapability::Both),
            thinking_probe: Some(ThinkingProbeResult {
                capability: ThinkingCapability::Both,
                error: None,
            }),
        };
        let resp = ModelResponse::from(record);
        let v = serde_json::to_value(&resp).expect("serialize");
        let probe = v
            .get("thinking_probe")
            .expect("thinking_probe should be in JSON");
        assert_eq!(probe.get("capability").unwrap(), "both");
        assert!(
            probe.get("error").is_none(),
            "error should be omitted when None"
        );
    }

    /// CLI and other clients must read `is_active` from GET /models — not `active`.
    #[test]
    fn anthropic_probe_url_minimax_china_style_base() {
        assert_eq!(
            super::anthropic_messages_probe_url(Some("https://api.minimaxi.com/anthropic")),
            "https://api.minimaxi.com/anthropic/v1/messages"
        );
    }

    #[test]
    fn anthropic_probe_url_official_default() {
        assert_eq!(
            super::anthropic_messages_probe_url(None),
            "https://api.anthropic.com/v1/messages"
        );
    }

    #[test]
    fn anthropic_probe_url_when_base_already_has_v1_suffix() {
        assert_eq!(
            super::anthropic_messages_probe_url(Some("https://api.anthropic.com/v1")),
            "https://api.anthropic.com/v1/messages"
        );
    }

    #[test]
    fn model_list_item_response_json_uses_is_active_snake_case() {
        let item = ModelListItem {
            supports_image_input: false,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            offering_id: "m3".into(),
            access_id: "self-hosted".into(),
            access_kind: ModelAccessKind::SelfHosted,
            access_label: "Self-hosted".into(),
            execution_placement: ModelExecutionPlacement::Server,
            name: "probe".into(),
            provider: "openai".into(),
            description: None,
            is_active: false,
            context_window: 128000,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: Some(ThinkingCapability::Both),
            pricing: None,
        };
        let resp = ModelListItemResponse::from(item);
        let v = serde_json::to_value(&resp).expect("serialize ModelListItemResponse");
        assert_eq!(v.get("is_active"), Some(&serde_json::Value::Bool(false)));
        assert_eq!(
            v.get("thinking_capability"),
            Some(&serde_json::json!("both"))
        );
        assert!(
            v.get("active").is_none(),
            "legacy key `active` must not be emitted; clients should use is_active"
        );
    }

    // -- PricingData edge cases used in cost calculation --

    #[test]
    fn pricing_data_zero_rates() {
        let p = PricingData {
            prompt: 0.0,
            completion: 0.0,
            cache_read: Some(0.0),
            cache_write: Some(0.0),
        };
        // Valid: free model
        assert_eq!(p.prompt, 0.0);
        assert_eq!(p.cache_read, Some(0.0));
    }

    #[test]
    fn pricing_data_very_large_rates() {
        let p: PricingData = serde_json::from_str(
            r#"{"prompt": 999.99, "completion": 999.99, "cache_read": 999.99}"#,
        )
        .unwrap();
        assert!(p.prompt > 100.0);
    }

    #[tokio::test]
    async fn validate_connectivity_mock_provider_skips_network() {
        let result = super::validate_connectivity_for_protocol(
            "mock",
            "any-model",
            "key",
            None,
            None,
            None,
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "mock provider should short-circuit to success"
        );
    }

    #[tokio::test]
    async fn validate_connectivity_unknown_provider_no_base_url_errors() {
        let result = super::validate_connectivity_for_protocol(
            "dashscope",
            "qwen-plus",
            "key",
            None,
            None,
            None,
            None,
        )
        .await;
        let msg = result.expect_err("should return an error").to_string();
        assert!(msg.contains("No base_url"), "got: {msg}");
    }

    #[tokio::test]
    async fn validate_connectivity_bedrock_no_base_url_errors() {
        let result = super::validate_connectivity_for_protocol(
            "bedrock",
            "anthropic.claude-3-5-sonnet-v1:0",
            "key",
            None,
            None,
            None,
            None,
        )
        .await;
        let msg = result.expect_err("should return an error").to_string();
        assert!(msg.contains("No base_url"), "got: {msg}");
    }

    #[tokio::test]
    async fn validate_connectivity_bedrock_invalid_base_url_errors() {
        let result = super::validate_connectivity_for_protocol(
            "bedrock",
            "anthropic.claude-3-5-sonnet-v1:0",
            "key",
            Some("not a url"),
            None,
            None,
            None,
        )
        .await;
        let msg = result.expect_err("should return an error").to_string();
        assert!(msg.contains("Invalid base_url"), "got: {msg}");
    }

    // ── memory model ranking: selector tag preference ──────────────────

    #[test]
    fn selector_tag_detected_in_tags_json() {
        // Simulates the tag matching logic from memory model ranking.
        let with_selector = r#"["chat", "selector"]"#;
        let without_selector = r#"["chat", "reasoning"]"#;
        let empty = "[]";

        assert!(with_selector.contains("\"selector\""));
        assert!(!without_selector.contains("\"selector\""));
        assert!(!empty.contains("\"selector\""));
    }

    #[test]
    fn rank_cheapest_among_selector_subset() {
        // Given 3 models where 2 have selector tag, picks cheapest selector.
        let all_entries = [
            (
                "expensive-main".to_string(),
                r#"{"prompt":0.000003,"completion":0.000015}"#.to_string(),
            ),
            (
                "qwen-flash".to_string(),
                r#"{"currency":"USD","unit":"per_token","prompt":0.00000015,"completion":0.0000015}"#.to_string(),
            ),
            (
                "qwen3-flash".to_string(),
                r#"{"currency":"USD","unit":"per_token","prompt":0.0000002,"completion":0.000002}"#.to_string(),
            ),
        ];
        // selector_rows indices: [1, 2]
        let selector_entries = [all_entries[1].clone(), all_entries[2].clone()];
        let best = rank_cheapest_index(&selector_entries);
        assert_eq!(
            selector_entries[best].0, "qwen-flash",
            "cheapest selector should be qwen-flash"
        );
    }

    #[test]
    fn memory_model_priority_prefers_nonthinking_selector() {
        assert!(
            memory_model_priority(true, Some(ThinkingCapability::None))
                < memory_model_priority(true, Some(ThinkingCapability::EffortOnly))
        );
        assert!(
            memory_model_priority(true, Some(ThinkingCapability::Both))
                < memory_model_priority(true, Some(ThinkingCapability::NativeOnly))
        );
    }

    #[test]
    fn memory_model_priority_prefers_general_nonthinking_over_selector_thinking_only() {
        assert!(
            memory_model_priority(false, Some(ThinkingCapability::None))
                < memory_model_priority(true, Some(ThinkingCapability::EffortOnly))
        );
    }

    #[test]
    fn memory_model_priority_unknown_capability_sits_between_off_and_thinking_only() {
        // No capability info (None) -> priority 1 (selector) or 3 (general).
        // It should be worse than known-off-compatible but better than thinking-only.
        let unknown_selector = memory_model_priority(true, None);
        let unknown_general = memory_model_priority(false, None);
        let off_selector = memory_model_priority(true, Some(ThinkingCapability::None));
        let off_general = memory_model_priority(false, Some(ThinkingCapability::None));
        let thinking_selector = memory_model_priority(true, Some(ThinkingCapability::EffortOnly));
        let thinking_general = memory_model_priority(false, Some(ThinkingCapability::NativeOnly));

        // Unknown is worse (higher number) than known off-compatible.
        assert!(off_selector < unknown_selector);
        assert!(off_general < unknown_general);

        // Unknown is better (lower number) than known thinking-only.
        assert!(unknown_selector < thinking_selector);
        assert!(unknown_general < thinking_general);
    }

    #[test]
    fn memory_model_priority_both_equals_none_for_sorting() {
        // Both and None (the value) both mean off-compatible — same priority tier.
        assert_eq!(
            memory_model_priority(true, Some(ThinkingCapability::Both)),
            memory_model_priority(true, Some(ThinkingCapability::None)),
        );
        assert_eq!(
            memory_model_priority(false, Some(ThinkingCapability::Both)),
            memory_model_priority(false, Some(ThinkingCapability::None)),
        );
    }

    // ── probe_thinking_behavior ──────────────────────────────────────────

    use std::sync::{Arc, Mutex};

    async fn spawn_probe_mock(
        captured: Arc<Mutex<Option<serde_json::Value>>>,
        response_body: serde_json::Value,
    ) -> String {
        use axum::{Router, routing::post};

        let handler = move |axum::Json(body): axum::Json<serde_json::Value>| {
            let captured = captured.clone();
            let resp = response_body.clone();
            async move {
                *astra_core::sync_poison::recover_mutex_lock(&captured) = Some(body);
                axum::Json(resp)
            }
        };
        let app = Router::new().route("/chat/completions", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        format!("http://{addr}")
    }

    // ── Provider-aware probe regression tests ─────────────────────────

    #[tokio::test]
    async fn connectivity_probe_uses_native_token_budget_and_classifies_provider_failures() {
        use axum::{Json, Router, http::HeaderMap, routing::post};
        for (provider, model, path, token_field, wrong_field) in [
            (
                "openai",
                "o3",
                "/chat/completions",
                "max_completion_tokens",
                "max_tokens",
            ),
            (
                "openai",
                "gpt-4o",
                "/chat/completions",
                "max_completion_tokens",
                "max_tokens",
            ),
            (
                "deepseek",
                "deepseek-chat",
                "/chat/completions",
                "max_tokens",
                "max_completion_tokens",
            ),
            (
                "deepseek",
                "deepseek-v4-flash",
                "/chat/completions",
                "max_tokens",
                "max_completion_tokens",
            ),
            (
                "anthropic",
                "claude-sonnet-4-5",
                "/v1/messages",
                "max_tokens",
                "max_completion_tokens",
            ),
        ] {
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let captured = calls.clone();
            let app = Router::new().route(
                path,
                post(move |headers: HeaderMap, Json(body): Json<Value>| {
                    captured.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    async move {
                        let auth = if provider == "anthropic" {
                            assert_eq!(headers["anthropic-version"], "2023-06-01");
                            headers.get("x-api-key").and_then(|v| v.to_str().ok())
                                == Some("valid-key")
                        } else {
                            headers.get("authorization").and_then(|v| v.to_str().ok())
                                == Some("Bearer valid-key")
                        };
                        let status = if !auth {
                            StatusCode::UNAUTHORIZED
                        } else if body["model"] != model {
                            StatusCode::NOT_FOUND
                        } else if body[token_field] != 32 || body.get(wrong_field).is_some() {
                            StatusCode::BAD_REQUEST
                        } else {
                            StatusCode::OK
                        };
                        let response = if status == StatusCode::OK && provider == "anthropic" {
                            serde_json::json!({"content":[{"type":"text","text":"ok"}]})
                        } else if status == StatusCode::OK {
                            serde_json::json!({"choices":[{"message":{"content":"ok"}}]})
                        } else {
                            serde_json::json!({"error":{"message":"fixture rejection"}})
                        };
                        (status, Json(response))
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let result = validate_connectivity_for_protocol(
                provider,
                model,
                "valid-key",
                Some(&base),
                None,
                None,
                None,
            )
            .await;
            assert!(result.is_ok(), "{provider}/{model}: {result:?}");
            for (key, model_id, expected) in [
                ("invalid-key", model, "HTTP 401"),
                ("valid-key", "missing-model", "HTTP 404"),
            ] {
                let result = validate_connectivity_for_protocol(
                    provider,
                    model_id,
                    key,
                    Some(&base),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap_err()
                .to_string();
                assert!(result.contains(expected), "{provider}: {result}");
            }
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
            task.abort();
        }
    }

    #[tokio::test]
    async fn connectivity_probe_accepts_generated_partial_output_once() {
        use axum::{Json, Router, routing::post};
        for (provider, path, endpoint, truncated, complete) in [
            (
                "openai",
                "/chat/completions",
                None,
                serde_json::json!({"choices":[{"message":{"content":null,"reasoning_content":"thinking"},"finish_reason":"length"}]}),
                serde_json::json!({"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}),
            ),
            (
                "anthropic",
                "/v1/messages",
                None,
                serde_json::json!({"content":[{"type":"text","text":"partial"}],"stop_reason":"max_tokens"}),
                serde_json::json!({"content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}),
            ),
            (
                "bedrock",
                "/model/model/converse",
                None,
                serde_json::json!({"output":{"message":{"content":[{"text":"partial"}]}},"stopReason":"max_tokens"}),
                serde_json::json!({"output":{"message":{"content":[{"text":"ok"}]}},"stopReason":"end_turn"}),
            ),
            (
                "openai",
                "/messages",
                Some("/messages"),
                serde_json::json!({"content":[{"type":"text","text":"partial"}],"stop_reason":"max_tokens"}),
                serde_json::json!({"content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}),
            ),
        ] {
            for mode in ["complete", "truncated", "invalid", "rate_limit"] {
                let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
                let app = Router::new().route(
                    path,
                    post({
                        let (captured, truncated, complete) =
                            (captured.clone(), truncated.clone(), complete.clone());
                        move |Json(body): Json<Value>| {
                            let (captured, truncated, complete) =
                                (captured.clone(), truncated.clone(), complete.clone());
                            async move {
                                let mut requests =
                                    astra_core::sync_poison::recover_mutex_lock(&captured);
                                requests.push(body);
                                let response = match mode {
                                    "rate_limit" => (
                                        StatusCode::TOO_MANY_REQUESTS,
                                        serde_json::json!({"error":"rate limit"}),
                                    ),
                                    "invalid" => {
                                        (StatusCode::OK, serde_json::json!({"status":"ok"}))
                                    }
                                    "truncated" => (StatusCode::OK, truncated),
                                    _ => (StatusCode::OK, complete),
                                };
                                (response.0, Json(response.1))
                            }
                        }
                    }),
                );
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                let result = validate_connectivity_for_protocol(
                    provider,
                    "model",
                    "key",
                    Some(&base),
                    None,
                    endpoint,
                    None,
                )
                .await;
                match mode {
                    "complete" | "truncated" => {
                        assert!(result.is_ok(), "{provider}/{path}: {result:?}")
                    }
                    "invalid" => assert!(matches!(result, Err(ModelProbeError::Response(_)))),
                    _ => assert!(matches!(
                        result,
                        Err(ModelProbeError::Http(StatusCode::TOO_MANY_REQUESTS))
                    )),
                }
                let requests = astra_core::sync_poison::recover_mutex_lock(&captured);
                assert_eq!(requests.len(), 1);
                for request in requests.iter() {
                    if endpoint.is_some() {
                        assert!(request.get("max_completion_tokens").is_none());
                    }
                    let tokens = if provider == "bedrock" {
                        &request["inferenceConfig"]["maxTokens"]
                    } else if provider == "openai" && endpoint.is_none() {
                        &request["max_completion_tokens"]
                    } else {
                        &request["max_tokens"]
                    };
                    assert_eq!(*tokens, 32);
                }
                task.abort();
            }
        }
    }

    #[tokio::test]
    async fn typesafe_probe_rejects_duplicate_json_keys() {
        use axum::{Router, routing::post};
        let app = Router::new().route(
            "/v1/systemone",
            post(|| async {
                r#"{"model":"m","answers":{"connected":{"type":"noul","noul":0.1,"noul":0.9}}}"#
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let result = validate_connectivity_for_protocol(
            "typesafe",
            "m",
            "key",
            Some(&base),
            None,
            None,
            None,
        )
        .await;
        assert!(matches!(result, Err(ModelProbeError::Response(_))));
        task.abort();
    }
    //
    // Based on real API recordings from 2026-05-04.
    // Each mock simulates the provider's actual response pattern.

    #[test]
    fn deepseek_probe_route_uses_typed_provider_or_authority_only() {
        assert!(is_deepseek_probe_route(
            "deepseek",
            "http://127.0.0.1:1234/v1"
        ));
        assert!(is_deepseek_probe_route(
            "openai",
            "https://api.deepseek.com/v1"
        ));
        assert!(!is_deepseek_probe_route(
            "openai",
            "https://deepseek-proxy.example.com/v1"
        ));
        assert!(!is_deepseek_probe_route(
            "openai",
            "https://provider.example/v1/deepseek"
        ));
    }

    /// Mock that responds differently based on enable_thinking in request.
    async fn spawn_dashscope_mock(supports_thinking: bool) -> String {
        use axum::{Router, routing::post};

        let handler = move |axum::Json(body): axum::Json<serde_json::Value>| async move {
            let enable = body.get("enable_thinking").and_then(|v| v.as_bool());
            assert_eq!(
                body["stream"], true,
                "DashScope thinking probes must support streaming-only deployments"
            );
            let has_reasoning = match (supports_thinking, enable) {
                (false, _) => false,
                (true, Some(false)) => false,
                (true, Some(true)) => true,
                (true, None) => false, // DashScope default: no thinking
            };
            let mut msg = serde_json::json!({"content": "Hello!"});
            if has_reasoning {
                msg["reasoning_content"] = serde_json::json!("thinking...");
            }
            let event =
                serde_json::json!({"choices": [{"index":0,"delta": msg, "finish_reason": "stop"}]});
            (
                [("content-type", "text/event-stream")],
                format!("data: {event}\n\ndata: [DONE]\n\n"),
            )
        };
        let app = Router::new().route("/chat/completions", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        format!("http://{addr}")
    }

    /// DashScope model that thinks by default (like glm-5.1, qwen3.6-plus).
    async fn spawn_dashscope_native_thinker_mock() -> String {
        use axum::{Router, routing::post};

        let handler = |axum::Json(body): axum::Json<serde_json::Value>| async move {
            let enable = body.get("enable_thinking").and_then(|v| v.as_bool());
            assert_eq!(body["stream"], true);
            let has_reasoning = match enable {
                Some(false) => false, // Suppression works
                _ => true,            // Default or explicit true → thinks
            };
            let mut msg = serde_json::json!({"content": "Hello!"});
            if has_reasoning {
                msg["reasoning_content"] = serde_json::json!("thinking...");
            }
            let event =
                serde_json::json!({"choices": [{"index":0,"delta": msg, "finish_reason": "stop"}]});
            (
                [("content-type", "text/event-stream")],
                format!("data: {event}\n\ndata: [DONE]\n\n"),
            )
        };
        let app = Router::new().route("/chat/completions", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        format!("http://{addr}")
    }

    /// DeepSeek V4 mock: default requests think, while the typed
    /// `thinking: {type: "disabled"}` request suppresses reasoning.
    async fn spawn_deepseek_v4_mock() -> String {
        use axum::{Router, routing::post};

        let handler = |axum::Json(body): axum::Json<serde_json::Value>| async move {
            let disabled = body
                .get("thinking")
                .and_then(|thinking| thinking.get("type"))
                .and_then(serde_json::Value::as_str)
                == Some("disabled");
            let mut msg = serde_json::json!({"content": "Hello!"});
            if !disabled {
                msg["reasoning_content"] = serde_json::json!("thinking...");
            }
            axum::Json(serde_json::json!({"choices": [{"message": msg, "finish_reason": "stop"}]}))
        };
        let app = Router::new().route("/chat/completions", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        format!("http://{addr}")
    }

    // ── DashScope qwen-plus: default=no think, enable_thinking works → Both ──
    #[tokio::test]
    async fn probe_dashscope_qwen_plus_both() {
        let base = spawn_dashscope_mock(true).await;
        let result = probe_thinking_behavior("dashscope", "qwen-plus", "k", Some(&base)).await;
        assert_eq!(result.capability, ThinkingCapability::Both, "{:?}", result);
    }

    // ── DashScope qwen2.5-3b: enable_thinking has no effect → None ──
    #[tokio::test]
    async fn probe_dashscope_qwen25_3b_none() {
        let base = spawn_dashscope_mock(false).await;
        let result = probe_thinking_behavior("dashscope", "qwen2.5-3b", "k", Some(&base)).await;
        assert_eq!(result.capability, ThinkingCapability::None, "{:?}", result);
        assert!(
            result.error.is_some(),
            "No visible reasoning is inconclusive, not proof of no capability"
        );
    }

    // ── DashScope glm-5.1: thinks by default, enable_thinking:false suppresses → Both ──
    #[tokio::test]
    async fn probe_dashscope_glm51_native_both() {
        let base = spawn_dashscope_native_thinker_mock().await;
        let result = probe_thinking_behavior("dashscope", "glm-5.1", "k", Some(&base)).await;
        assert_eq!(result.capability, ThinkingCapability::Both, "{:?}", result);
    }

    // ── DeepSeek V4: typed suppression is probed independently of model text ──
    #[tokio::test]
    async fn probe_deepseek_v4_supports_typed_suppression() {
        let base = spawn_deepseek_v4_mock().await;
        let result =
            probe_thinking_behavior("deepseek", "deepseek-v4-flash", "k", Some(&base)).await;
        assert_eq!(result.capability, ThinkingCapability::Both, "{result:?}");
    }

    // ── MiniMax: always has <think> tags → NativeOnly ──
    #[tokio::test]
    async fn probe_minimax_native_only() {
        let captured = Arc::new(Mutex::new(None));
        let base = spawn_probe_mock(
            captured.clone(),
            serde_json::json!({
                "choices": [{"message": {
                    "content": "<think>reasoning</think>\n\nHello!"
                }, "finish_reason":"stop"}]
            }),
        )
        .await;
        let result = probe_thinking_behavior("openai", "MiniMax-M2.5", "k", Some(&base)).await;
        assert!(result.error.is_none());
        assert_eq!(result.capability, ThinkingCapability::NativeOnly);
        let captured = captured.lock().unwrap();
        let body = captured.as_ref().unwrap();
        for field in ["thinking", "enable_thinking", "reasoning_effort"] {
            assert!(
                body.get(field).is_none(),
                "Unknown protocol must not guess a control"
            );
        }
    }

    // ── Error paths ──
    #[tokio::test]
    async fn probe_unreachable_server_returns_none() {
        let result = probe_thinking_behavior("openai", "m", "k", Some("http://127.0.0.1:1")).await;
        assert_eq!(result.capability, ThinkingCapability::None);
        // After fix: error is surfaced, not silently swallowed
        assert!(
            result.error.is_some(),
            "unreachable server should surface error, got None"
        );
    }

    #[tokio::test]
    async fn probe_no_base_url_returns_error() {
        let result = probe_thinking_behavior("dashscope", "m", "k", None).await;
        assert!(result.error.is_some());
        assert!(result.error.unwrap().contains("No base_url"));
    }

    // ── create_model does NOT probe; check_model does ─────────────────

    /// Mock provider skips probe entirely — no network I/O.
    #[tokio::test]
    async fn probe_mock_provider_skips_network() {
        let result =
            probe_thinking_behavior("mock", "test-model", "k", Some("http://127.0.0.1:1")).await;
        assert_eq!(result.capability, ThinkingCapability::None);
        assert!(
            result.error.is_none(),
            "mock provider should skip cleanly, not error"
        );
    }

    #[test]
    fn user_model_requests_redact_credentials_in_debug_output() {
        let create = UserModelCreateRequestData {
            connection_id: None,
            inference_protocol: None,
            responses_reasoning_history: None,
            name: "deepseek".into(),
            provider: "deepseek".into(),
            model: "deepseek-chat".into(),
            base_url: None,
            api_key: "sk-user-secret".into(),
            context_window: 128_000,
            is_default: true,
        };
        let update = UserModelUpdateRequestData {
            api_key: Some("sk-rotated-secret".into()),
            ..Default::default()
        };
        assert!(!format!("{create:?}").contains("sk-user-secret"));
        assert!(!format!("{update:?}").contains("sk-rotated-secret"));
    }

    #[test]
    fn empty_cloud_byok_access_projects_a_user_configuration_action() {
        let projection = project_model_access(
            vec![DeclaredModelAccess {
                id: "cloud-byok".into(),
                kind: ModelAccessKind::CloudByok,
                label: "Cloud BYOK".into(),
                execution_placement: ModelExecutionPlacement::Server,
                availability: ModelAccessAvailability::Ready,
            }],
            Vec::new(),
            "2026-09-06T00:00:00Z".into(),
        )
        .expect("Cloud BYOK setup projection");
        assert_eq!(projection.accesses.len(), 1);
        assert_eq!(
            projection.accesses[0].actions,
            vec![ModelAccessAction::ConfigureCloudByokModels]
        );
    }

    #[test]
    fn user_model_api_keys_reject_ambiguous_whitespace_and_controls() {
        assert!(validate_user_model_api_key("sk-valid").is_ok());
        for invalid in ["", " sk-key", "sk-key ", "sk\nkey"] {
            assert!(validate_user_model_api_key(invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn user_byok_endpoint_selection_requires_explicit_compatible_mode() {
        assert_eq!(
            user_byok_base_url("openai", None).unwrap(),
            "https://api.openai.com/v1"
        );
        assert_eq!(
            user_byok_base_url("anthropic", None).unwrap(),
            "https://api.anthropic.com"
        );
        assert_eq!(
            user_byok_base_url("deepseek", None).unwrap(),
            "https://api.deepseek.com"
        );
        let error = user_byok_base_url("custom", None).unwrap_err();
        assert_eq!(error.0, StatusCode::BAD_REQUEST);
        assert!(error.1.detail.contains("Unsupported BYOK provider"));
        for provider in ["openai", "anthropic", "deepseek", "unknown"] {
            assert!(user_byok_base_url(provider, Some("https://gateway.example/v1")).is_err());
        }
        assert!(user_byok_base_url("openai-compatible", None).is_err());
        assert!(user_byok_base_url("openai-compatible", Some("http://127.0.0.1:1234/v1")).is_err());
        assert_eq!(
            user_byok_base_url("openai-compatible", Some("https://gateway.example/v1/")).unwrap(),
            "https://gateway.example/v1"
        );
    }

    #[test]
    fn deepseek_test_endpoint_requires_a_nonzero_loopback_address() {
        let service = DatabaseModelService::new(
            MatrixOneSettings::from_env(),
            Arc::new(FernetTokenEncryptor::new("fixture-key").unwrap()),
        );
        for address in ["127.0.0.1:0", "192.0.2.1:8000", "0.0.0.0:8000"] {
            assert!(
                service
                    .clone()
                    .with_deepseek_test_endpoint(address.parse().unwrap())
                    .is_err()
            );
        }
        let address = "127.0.0.1:8000".parse().unwrap();
        let service = service.with_deepseek_test_endpoint(address).unwrap();
        assert_eq!(service.deepseek_test_endpoint, Some(address));
    }
}
