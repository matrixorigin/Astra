//! Thinking/extended-reasoning configuration for LLM requests.
//!
//! Provides a provider-agnostic [`ThinkingConfig`] that each provider maps to its
//! native wire format. Designed for extensibility — new modes (e.g., future
//! "auto" heuristic) can be added as variants without breaking existing callers.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Provider-agnostic thinking configuration.
///
/// # Wire format per provider
///
/// | Variant | Bedrock Converse | Anthropic Messages | OpenAI-compatible |
/// |---------|------------------|--------------------|-------------------|
/// | `Off` | (no field) | (no field) | (no field) |
/// | `Enabled{budget}` | `additionalModelRequestFields.thinking` | `thinking` | provider-specific (`enable_thinking` for DashScope/Qwen) |
/// | `Adaptive{effort}` | `additionalModelRequestFields.{thinking,output_config}` | `thinking` + `output_config.effort` | `reasoning_effort` (or provider-specific thinking flag) |
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum ThinkingConfig {
    /// Preserve the admitted Offering/provider default without emitting or
    /// removing reasoning controls.
    ModelDefault,
    /// Thinking disabled (default).
    #[default]
    Off,
    /// Enable a protocol's binary thinking switch, without inventing an
    /// unsupported effort or token budget.
    On {},
    /// Fixed budget thinking — model uses up to `budget_tokens` for reasoning.
    /// Compatible with Claude 3.7 Sonnet, Claude 4 Sonnet/Opus/Haiku.
    Enabled { budget_tokens: u32 },
    /// Adaptive thinking — model decides how much to think.
    /// Compatible with Claude Opus 4.6+, Sonnet 4.6+.
    /// For generic OpenAI-compatible providers, maps to `reasoning_effort`.
    Adaptive {
        #[serde(default = "default_effort")]
        effort: ThinkingEffort,
    },
}

/// Effort level for adaptive thinking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingEffort {
    Low,
    Medium,
    High,
    #[serde(rename = "xhigh")]
    XHigh,
    Max,
}

/// Native wire controls for thinking on OpenAI-compatible endpoints.
///
/// This is endpoint protocol knowledge, not a model-name heuristic.  The
/// runtime uses it only after the route has been admitted, so an ordinary
/// OpenAI-compatible proxy never receives an extension field it did not
/// advertise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenAiThinkingControl {
    /// DashScope/Qwen-compatible `enable_thinking` flag.
    EnableThinkingFlag,
    /// DeepSeek V4-compatible `thinking: {type: disabled|enabled}` object.
    ThinkingObject,
    /// No known native suppression wire format.
    None,
}

fn default_effort() -> ThinkingEffort {
    ThinkingEffort::High
}

impl From<&astra_turn_types::ReasoningRequirement> for ThinkingConfig {
    fn from(requirement: &astra_turn_types::ReasoningRequirement) -> Self {
        use astra_turn_types::{ReasoningEffort, ReasoningRequirement};
        match requirement {
            ReasoningRequirement::ModelDefault => Self::ModelDefault,
            ReasoningRequirement::Off => Self::Off,
            ReasoningRequirement::On {} => Self::On {},
            ReasoningRequirement::Budget { tokens } => Self::Enabled {
                budget_tokens: *tokens,
            },
            ReasoningRequirement::Effort { effort } => Self::Adaptive {
                effort: match effort {
                    ReasoningEffort::Low => ThinkingEffort::Low,
                    ReasoningEffort::Medium => ThinkingEffort::Medium,
                    ReasoningEffort::High => ThinkingEffort::High,
                    ReasoningEffort::XHigh => ThinkingEffort::XHigh,
                    ReasoningEffort::Max => ThinkingEffort::Max,
                },
            },
        }
    }
}

impl From<&ThinkingConfig> for astra_turn_types::ReasoningRequirement {
    fn from(config: &ThinkingConfig) -> Self {
        use astra_turn_types::{ReasoningEffort, ReasoningRequirement};
        match config {
            ThinkingConfig::ModelDefault => ReasoningRequirement::ModelDefault,
            ThinkingConfig::Off => ReasoningRequirement::Off,
            ThinkingConfig::On {} => ReasoningRequirement::On {},
            ThinkingConfig::Enabled { budget_tokens } => ReasoningRequirement::Budget {
                tokens: *budget_tokens,
            },
            ThinkingConfig::Adaptive { effort } => ReasoningRequirement::Effort {
                effort: match effort {
                    ThinkingEffort::Low => ReasoningEffort::Low,
                    ThinkingEffort::Medium => ReasoningEffort::Medium,
                    ThinkingEffort::High => ReasoningEffort::High,
                    ThinkingEffort::XHigh => ReasoningEffort::XHigh,
                    ThinkingEffort::Max => ReasoningEffort::Max,
                },
            },
        }
    }
}

impl ThinkingConfig {
    /// Prefer low effort on Responses: disabling reasoning is itself an explicit
    /// effort (none), not omission of a switch. Other protocols prefer suppression.
    /// Low effort does not guarantee an output budget.
    pub fn bounded_auxiliary(
        provider: &str,
        capability: Option<&str>,
        protocol: astra_core::model_wire::thinking::ThinkingProtocol,
        supported_efforts: Option<&[String]>,
    ) -> Self {
        let low = Self::Adaptive {
            effort: ThinkingEffort::Low,
        };
        let candidates = match protocol {
            astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning => {
                if supported_efforts.is_none() {
                    return Self::ModelDefault;
                }
                [low, Self::Off, Self::ModelDefault]
            }
            _ => [Self::Off, low, Self::ModelDefault],
        };
        candidates
            .into_iter()
            .find(|config| {
                config.is_supported_by(provider, capability, protocol)
                    && config.is_within_declared_efforts(supported_efforts)
            })
            .expect("model default is always admissible")
    }

    /// A gateway's exact effort inventory narrows its general protocol capability.
    /// An absent inventory preserves the existing catalog/probe contract.
    pub fn is_within_declared_efforts(&self, supported_efforts: Option<&[String]>) -> bool {
        match (self, supported_efforts) {
            (Self::Off, Some(allowed)) => allowed.iter().any(|value| value == "none"),
            (Self::Adaptive { effort }, Some(allowed)) => {
                allowed.iter().any(|value| value == effort_str(*effort))
            }
            _ => true,
        }
    }

    /// One exact control contract for selection and execution admission.
    /// Capability is the catalog's machine-owned value, not provider prose.
    pub fn is_supported_by(
        &self,
        provider: &str,
        capability: Option<&str>,
        protocol: astra_core::model_wire::thinking::ThinkingProtocol,
    ) -> bool {
        use astra_core::model_wire::thinking::ThinkingProtocol;
        let native = matches!(provider, "anthropic" | "bedrock");
        match self {
            Self::ModelDefault => true,
            Self::Off => {
                capability == Some("none")
                    || capability == Some("both")
                        && (native
                            || protocol.can_disable()
                            || protocol == ThinkingProtocol::ResponsesReasoning)
            }
            Self::On {} => {
                capability == Some("both")
                    && matches!(
                        protocol,
                        ThinkingProtocol::EnableThinking
                            | ThinkingProtocol::Moonshot
                            | ThinkingProtocol::ThinkingObject
                    )
                    && !native
            }
            Self::Enabled { budget_tokens } => {
                *budget_tokens >= 1024 && capability == Some("both") && native
            }
            Self::Adaptive { effort } => {
                (!matches!(effort, ThinkingEffort::XHigh)
                    || protocol == ThinkingProtocol::ResponsesReasoning)
                    && matches!(capability, Some("both" | "effort_only"))
                    && (native
                        || matches!(
                            protocol,
                            ThinkingProtocol::ReasoningEffort
                                | ThinkingProtocol::ThinkingObject
                                | ThinkingProtocol::ResponsesReasoning
                        ))
            }
        }
    }

    /// Exact budget controls cannot be silently shrunk to fit output policy.
    pub fn validate_output_budget(&self, output_limit: u64) -> Result<(), String> {
        if let Self::Enabled { budget_tokens } = self
            && (*budget_tokens < 1024 || u64::from(*budget_tokens) >= output_limit)
        {
            return Err(format!(
                "reasoning budget {budget_tokens} must be at least 1024 and below output limit {output_limit}"
            ));
        }
        Ok(())
    }

    /// Final OpenAI-chat emission shared with the model probe's wire contract.
    /// This is deliberately independent of model names and endpoint heuristics.
    pub fn apply_openai_protocol(
        &self,
        body: &mut Value,
        protocol: astra_core::model_wire::thinking::ThinkingProtocol,
    ) {
        if matches!(self, Self::ModelDefault) {
            return;
        }
        let effort = match self {
            Self::Adaptive { effort } => Some(effort_str(*effort)),
            _ => None,
        };
        protocol.apply(body, self.is_enabled(), effort);
    }

    pub fn is_off(&self) -> bool {
        matches!(self, Self::Off)
    }

    pub fn is_enabled(&self) -> bool {
        matches!(
            self,
            Self::On {} | Self::Enabled { .. } | Self::Adaptive { .. }
        )
    }

    /// Apply thinking config to a Bedrock Converse request body.
    /// Sets `additionalModelRequestFields.thinking` and removes incompatible fields.
    pub fn apply_bedrock(&self, body: &mut Value) {
        match self {
            Self::ModelDefault | Self::On {} => {}
            Self::Off => {}
            Self::Enabled { budget_tokens } => {
                body["additionalModelRequestFields"] = json!({
                    "thinking": {
                        "type": "enabled",
                        "budget_tokens": budget_tokens
                    }
                });
                // Thinking is incompatible with temperature
                remove_temperature_from_inference_config(body);
            }
            Self::Adaptive { effort } => {
                // Opus 4.7+ defaults display to "omitted" (thinking block present
                // but text empty). Explicitly request "summarized" so the CLI can
                // show a thinking preview.
                body["additionalModelRequestFields"] = json!({
                    "thinking": {
                        "type": "adaptive",
                        "display": "summarized"
                    },
                    "output_config": {
                        "effort": effort_str(*effort)
                    }
                });
                remove_temperature_from_inference_config(body);
            }
        }
    }

    /// Apply thinking config to an Anthropic Messages API request body.
    /// Sets top-level `thinking` field and removes incompatible fields.
    pub fn apply_anthropic(&self, body: &mut Value) {
        match self {
            Self::ModelDefault | Self::On {} => {}
            Self::Off => {}
            Self::Enabled { budget_tokens } => {
                body["thinking"] = json!({
                    "type": "enabled",
                    "budget_tokens": budget_tokens
                });
                // Thinking is incompatible with temperature/top_p/top_k
                remove_key(body, "temperature");
                remove_key(body, "top_p");
                remove_key(body, "top_k");
            }
            Self::Adaptive { effort } => {
                body["thinking"] = json!({
                    "type": "adaptive",
                    "display": "summarized"
                });
                body["output_config"] = json!({
                    "effort": effort_str(*effort)
                });
                remove_key(body, "temperature");
                remove_key(body, "top_p");
                remove_key(body, "top_k");
            }
        }
    }

    /// Apply thinking config to an OpenAI-compatible request body.
    /// Only Adaptive maps to `reasoning_effort`; Enabled is a no-op for OpenAI.
    pub fn apply_openai(&self, body: &mut Value) {
        match self {
            Self::ModelDefault | Self::On {} => {}
            Self::Off => {}
            Self::Enabled { .. } => {
                // OpenAI doesn't have a budget-based thinking mode.
                // Some providers (DeepSeek) use <think> tags automatically.
                // No-op for now; extensible for future providers.
            }
            Self::Adaptive { effort } => {
                body["reasoning_effort"] = json!(effort_str(*effort));
            }
        }
    }

    /// Apply thinking suppression to an OpenAI-compatible request body.
    ///
    /// For direct HTTP callers (memory extraction, relevance filtering) that
    /// bypass the full LLM pipeline in `build_provider_request_body`.
    /// Checks both `provider` string and `base_url` to detect DashScope,
    /// since many configs use `provider: "openai"` with a DashScope base_url.
    pub fn apply_openai_suppression(&self, body: &mut Value, provider: &str, base_url: &str) {
        if !self.is_off() {
            return;
        }
        match openai_thinking_control(provider, base_url) {
            OpenAiThinkingControl::EnableThinkingFlag => {
                body["enable_thinking"] = json!(false);
            }
            OpenAiThinkingControl::ThinkingObject => {
                body["thinking"] = json!({"type": "disabled"});
            }
            OpenAiThinkingControl::None => {}
        }
    }

    /// Serialize to JSON for inclusion in the chat payload sent to the server.
    pub fn to_payload_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(json!("off"))
    }

    /// Deserialize from the `thinking` field in the chat payload.
    ///
    /// Only the current tagged wire shape is accepted. Malformed or unknown
    /// control input is an admission error, never an implicit request to turn
    /// reasoning off.
    pub fn from_payload_value(v: &Value) -> Result<Self, String> {
        serde_json::from_value::<Self>(v.clone())
            .map_err(|error| format!("invalid thinking configuration: {error}"))
    }
}

/// Convert the effective turn thinking config into the fork-prefix metadata slice.
///
/// Native reasoning models can require replay-safe assistant reasoning fields even
/// when Astra did not surface an explicit `(thinking...)` selector suffix. We still
/// encode those captures as enabled so forked children preserve valid replay.
pub fn fork_capture_thinking_slice(
    thinking: &ThinkingConfig,
    provider: &str,
    model: &str,
) -> Option<crate::fork_prefix::ThinkingConfigSlice> {
    match thinking {
        ThinkingConfig::ModelDefault => None,
        ThinkingConfig::On {} => Some(crate::fork_prefix::ThinkingConfigSlice {
            enabled: true,
            budget_tokens: 0,
            kind: "on".to_string(),
        }),
        ThinkingConfig::Off => {
            crate::reasoning_capabilities::reasoning_capabilities(provider, model)
                .requires_replay()
                .then(|| crate::fork_prefix::ThinkingConfigSlice {
                    enabled: true,
                    budget_tokens: 0,
                    kind: "native".to_string(),
                })
        }
        ThinkingConfig::Enabled { budget_tokens } => {
            Some(crate::fork_prefix::ThinkingConfigSlice {
                enabled: true,
                budget_tokens: *budget_tokens,
                kind: "enabled".to_string(),
            })
        }
        ThinkingConfig::Adaptive { effort } => Some(crate::fork_prefix::ThinkingConfigSlice {
            enabled: true,
            budget_tokens: 0,
            // Effort level participates in cache identity: a `low` parent
            // and a `max` parent send different `output_config.effort` on
            // the wire, so reusing one's cache for the other corrupts the
            // child's first-round response. Encode it into `kind` so
            // `ForkPrefix::identity_hash` separates the buckets.
            kind: format!("adaptive:{}", effort.as_str()),
        }),
    }
}

impl ThinkingEffort {
    pub fn as_str(self) -> &'static str {
        effort_str(self)
    }
}

impl fmt::Display for ThinkingEffort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Display for ThinkingConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ThinkingConfig::ModelDefault => write!(f, "model_default"),
            ThinkingConfig::On {} => write!(f, "on"),
            ThinkingConfig::Off => write!(f, "off"),
            ThinkingConfig::Enabled { budget_tokens } => {
                write!(f, "enabled(budget:{})", budget_tokens)
            }
            ThinkingConfig::Adaptive { effort } => write!(f, "adaptive({})", effort),
        }
    }
}

fn effort_str(e: ThinkingEffort) -> &'static str {
    match e {
        ThinkingEffort::Low => "low",
        ThinkingEffort::Medium => "medium",
        ThinkingEffort::High => "high",
        ThinkingEffort::XHigh => "xhigh",
        ThinkingEffort::Max => "max",
    }
}

fn remove_temperature_from_inference_config(body: &mut Value) {
    if let Some(ic) = body
        .get_mut("inferenceConfig")
        .and_then(Value::as_object_mut)
    {
        ic.remove("temperature");
    }
}

fn remove_key(body: &mut Value, key: &str) {
    if let Some(obj) = body.as_object_mut() {
        obj.remove(key);
    }
}

// ─── Model-based thinking inference ─────────────────────────────────────────

/// Encode a ThinkingConfig as a model name suffix for storage in state.model.
pub fn thinking_suffix_for(config: &ThinkingConfig) -> String {
    match config {
        ThinkingConfig::ModelDefault => String::new(),
        ThinkingConfig::Off => "(thinking:off)".to_string(),
        ThinkingConfig::On {} => "(thinking:on)".to_string(),
        ThinkingConfig::Enabled { budget_tokens } => {
            format!("(thinking:budget:{})", budget_tokens)
        }
        ThinkingConfig::Adaptive { effort } => format!("(thinking:{effort})"),
    }
}

/// Parse an effort token (`low` | `medium` | `high` | `xhigh` | `max` ) into `ThinkingEffort`.
fn parse_effort_token(token: &str) -> Option<ThinkingEffort> {
    match token {
        "low" => Some(ThinkingEffort::Low),
        "medium" => Some(ThinkingEffort::Medium),
        "high" => Some(ThinkingEffort::High),
        "xhigh" => Some(ThinkingEffort::XHigh),
        "max" => Some(ThinkingEffort::Max),
        _ => None,
    }
}

/// Parse a model selector string. If it ends with a thinking suffix, strip it
/// and return the real model name + corresponding ThinkingConfig.
/// Otherwise return the original name + Off.
///
/// Recognized suffixes (longest/most-specific first):
///   - `(thinking:budget:N)` → `Enabled { budget_tokens: N }`
///   - `(thinking:low|medium|high|xhigh|max)` → `Adaptive { effort }`
///   - `(thinking)` → `Adaptive { effort: High }` (shorthand)
pub fn resolve_model_thinking(model_selector: &str) -> (&str, ThinkingConfig) {
    // Fast path: no trailing ')' → no suffix possible.
    if !model_selector.ends_with(')') {
        return (model_selector, ThinkingConfig::Off);
    }

    // Find the opening '(' for the trailing group and extract its payload.
    let Some(open) = model_selector.rfind('(') else {
        return (model_selector, ThinkingConfig::Off);
    };
    let inner = &model_selector[open + 1..model_selector.len() - 1];
    let base = model_selector[..open].trim_end();

    match inner {
        "thinking:on" => return (base, ThinkingConfig::On {}),
        "thinking:off" => return (base, ThinkingConfig::Off),
        _ => {}
    }

    // "thinking:budget:N" — Enabled with explicit budget.
    if let Some(n_str) = inner.strip_prefix("thinking:budget:") {
        if let Ok(budget_tokens) = n_str.parse::<u32>() {
            return (base, ThinkingConfig::Enabled { budget_tokens });
        }
        return (model_selector, ThinkingConfig::Off);
    }

    // "thinking:<effort>" — Adaptive with explicit effort.
    if let Some(effort_token) = inner.strip_prefix("thinking:") {
        if let Some(effort) = parse_effort_token(effort_token) {
            return (base, ThinkingConfig::Adaptive { effort });
        }
        return (model_selector, ThinkingConfig::Off);
    }

    // Bare "thinking" — shorthand for Adaptive{High}.
    if inner == "thinking" {
        return (
            base,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High,
            },
        );
    }

    (model_selector, ThinkingConfig::Off)
}

/// Parse an optional thinking suffix as a request override.
///
/// A plain model selector carries no request to disable reasoning, so it uses
/// the admitted Offering's default. Explicit typed `ThinkingConfig::Off`
/// remains available at request boundaries that support it; the legacy model
/// Explicit on/off suffixes preserve that distinction across model selection.
pub fn resolve_model_thinking_request(model_selector: &str) -> (&str, ThinkingConfig) {
    let (base_model, config) = resolve_model_thinking(model_selector);
    if base_model == model_selector && matches!(config, ThinkingConfig::Off) {
        (base_model, ThinkingConfig::ModelDefault)
    } else {
        (base_model, config)
    }
}

// ─── Two-level /model selection ─────────────────────────────────────────────

/// A selectable thinking option shown in the /model second-level prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThinkingOption {
    /// Display label (e.g., "Normal", "Thinking (High)", "Thinking (Max)")
    pub label: &'static str,
    /// The ThinkingConfig to use when this option is selected.
    pub config: ThinkingConfig,
    /// Whether this is the default selection (shown with ← marker).
    pub is_default: bool,
}

/// Return the selectable controls for the observed capability and protocol,
/// restricted to the offering's declared efforts when present.
pub fn thinking_options(
    provider: Option<&str>,
    thinking_capability: Option<&str>,
    protocol: astra_core::model_wire::thinking::ThinkingProtocol,
    supported_efforts: Option<&[String]>,
) -> Vec<ThinkingOption> {
    let options = match thinking_capability {
        Some("both" | "effort_only")
            if protocol
                == astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning
                || (thinking_capability == Some("effort_only")
                    && protocol
                        == astra_core::model_wire::thinking::ThinkingProtocol::ReasoningEffort
                    && supported_efforts.is_some()) =>
        {
            let mut options = vec![ThinkingOption {
                label: "Model default",
                config: ThinkingConfig::ModelDefault,
                is_default: true,
            }];
            if thinking_capability == Some("both") {
                options.push(ThinkingOption {
                    label: "Off",
                    config: ThinkingConfig::Off,
                    is_default: false,
                });
            }
            for (label, effort) in [
                ("Low", ThinkingEffort::Low),
                ("Medium", ThinkingEffort::Medium),
                ("High", ThinkingEffort::High),
                ("Extra high", ThinkingEffort::XHigh),
                ("Max", ThinkingEffort::Max),
            ] {
                options.push(ThinkingOption {
                    label,
                    config: ThinkingConfig::Adaptive { effort },
                    is_default: false,
                });
            }
            options
        }
        Some("both") => {
            if matches!(
                protocol,
                astra_core::model_wire::thinking::ThinkingProtocol::EnableThinking
                    | astra_core::model_wire::thinking::ThinkingProtocol::Moonshot
            ) {
                vec![
                    ThinkingOption {
                        label: "Normal",
                        config: ThinkingConfig::Off,
                        is_default: true,
                    },
                    ThinkingOption {
                        label: "Thinking",
                        config: ThinkingConfig::On {},
                        is_default: false,
                    },
                ]
            } else {
                thinking_options_for_adaptive_reasoning()
            }
        }
        Some("effort_only") => thinking_options_for_effort_only(),
        None | Some("none") | Some("native_only") => vec![],
        Some(other) => {
            tracing::warn!(
                thinking_capability = %other,
                provider = ?provider,
                "unknown thinking_capability value — no picker",
            );
            vec![]
        }
    };
    options
        .into_iter()
        .filter(|option| {
            option.config.is_supported_by(
                provider.unwrap_or_default(),
                thinking_capability,
                protocol,
            )
        })
        .filter(|option| option.config.is_within_declared_efforts(supported_efforts))
        .collect()
}

fn thinking_options_for_adaptive_reasoning() -> Vec<ThinkingOption> {
    vec![
        ThinkingOption {
            label: "Normal",
            config: ThinkingConfig::Off,
            is_default: false,
        },
        ThinkingOption {
            label: "Thinking (Low)",
            config: ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
            is_default: false,
        },
        ThinkingOption {
            label: "Thinking (High)",
            config: ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High,
            },
            is_default: true,
        },
        ThinkingOption {
            label: "Thinking (Max)",
            config: ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Max,
            },
            is_default: false,
        },
    ]
}

fn thinking_options_for_effort_only() -> Vec<ThinkingOption> {
    vec![
        ThinkingOption {
            label: "Thinking (Low)",
            config: ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
            is_default: false,
        },
        ThinkingOption {
            label: "Thinking (High)",
            config: ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High,
            },
            is_default: true,
        },
        ThinkingOption {
            label: "Thinking (Max)",
            config: ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Max,
            },
            is_default: false,
        },
    ]
}

/// Returns `true` if the provider string alone identifies a DashScope endpoint.
pub fn provider_may_think_natively(provider: &str) -> bool {
    astra_core::model_wire::thinking::is_dashscope_provider(provider)
}

/// Returns `true` if the endpoint needs `enable_thinking` flag.
/// Checks both provider string and base_url since many configs use
/// `provider: "openai"` with a DashScope base_url.
pub fn needs_dashscope_thinking_flag(provider: &str, base_url: &str) -> bool {
    astra_core::model_wire::thinking::canonical_thinking_protocol(provider, base_url, "")
        == astra_core::model_wire::thinking::ThinkingProtocol::EnableThinking
}

/// Compatibility projection for callers without a concrete upstream model.
/// The shared adapter registry is the only endpoint-protocol owner.
pub fn openai_thinking_control(provider: &str, base_url: &str) -> OpenAiThinkingControl {
    use astra_core::model_wire::thinking::{ThinkingProtocol, canonical_thinking_protocol};
    match canonical_thinking_protocol(provider, base_url, "") {
        ThinkingProtocol::EnableThinking => OpenAiThinkingControl::EnableThinkingFlag,
        ThinkingProtocol::ThinkingObject => OpenAiThinkingControl::ThinkingObject,
        _ => OpenAiThinkingControl::None,
    }
}

/// Strip `<think>...</think>` XML tags from model output, returning only
/// the non-reasoning content.
///
/// Safety net for native-thinking models (DeepSeek, Qwen3) that may ignore
/// API-level thinking suppression and still emit reasoning blocks.
pub fn strip_think_tags(text: &str) -> String {
    if !text.contains("<think>") {
        return text.to_string();
    }
    let mut cleaned = String::with_capacity(text.len());
    let mut pos = 0;
    while let Some(start) = text[pos..].find("<think>") {
        let abs_start = pos + start;
        cleaned.push_str(&text[pos..abs_start]);
        if let Some(end) = text[abs_start..].find("</think>") {
            pos = abs_start + end + "</think>".len();
        } else {
            // Unclosed <think> — discard the rest as reasoning
            pos = text.len();
        }
    }
    cleaned.push_str(&text[pos..]);
    cleaned
}

#[cfg(test)]
mod tests {
    #[test]
    fn declared_chat_efforts_offer_default_and_only_supported_depths() {
        let allowed = vec!["medium".to_owned(), "max".to_owned()];
        let protocol = astra_core::model_wire::thinking::ThinkingProtocol::ReasoningEffort;
        let options = super::thinking_options(
            Some("openai"),
            Some("effort_only"),
            protocol,
            Some(&allowed),
        );
        let labels: Vec<_> = options.iter().map(|option| option.label).collect();
        assert_eq!(labels, ["Model default", "Medium", "Max"]);
        for (option, expected) in options.iter().zip([None, Some("medium"), Some("max")]) {
            let mut body = serde_json::json!({});
            option.config.apply_openai_protocol(&mut body, protocol);
            assert_eq!(
                body.get("reasoning_effort").map(|v| v.as_str().unwrap()),
                expected
            );
        }
    }

    #[test]
    fn shared_reasoning_requirement_preserves_every_model_control() {
        use super::{ThinkingConfig, ThinkingEffort};
        use astra_turn_types::ReasoningRequirement;

        let configurations = [
            ThinkingConfig::ModelDefault,
            ThinkingConfig::Off,
            ThinkingConfig::On {},
            ThinkingConfig::Enabled {
                budget_tokens: 2048,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Medium,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::XHigh,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Max,
            },
        ];
        for config in configurations {
            let request = ReasoningRequirement::from(&config);
            let wire = serde_json::to_value(&request).unwrap();
            let decoded: ReasoningRequirement = serde_json::from_value(wire).unwrap();
            assert_eq!(ThinkingConfig::from(&decoded), config);
        }
    }

    #[test]
    fn responses_picker_and_selectors_preserve_declared_efforts() {
        use astra_core::model_wire::thinking::ThinkingProtocol;
        let allowed = vec!["high".into(), "xhigh".into()];
        let options: Vec<_> = thinking_options(
            Some("chatgpt"),
            Some("effort_only"),
            ThinkingProtocol::ResponsesReasoning,
            Some(&allowed),
        );
        assert_eq!(
            options.iter().map(|o| o.config.clone()).collect::<Vec<_>>(),
            vec![
                ThinkingConfig::ModelDefault,
                ThinkingConfig::Adaptive {
                    effort: ThinkingEffort::High
                },
                ThinkingConfig::Adaptive {
                    effort: ThinkingEffort::XHigh
                }
            ]
        );
        let allowed = vec!["none".into(), "medium".into(), "xhigh".into()];
        let options: Vec<_> = thinking_options(
            Some("openai"),
            Some("both"),
            ThinkingProtocol::ResponsesReasoning,
            Some(&allowed),
        )
        .into_iter()
        .map(|option| option.config)
        .collect();
        assert_eq!(
            options,
            vec![
                ThinkingConfig::ModelDefault,
                ThinkingConfig::Off,
                ThinkingConfig::Adaptive {
                    effort: ThinkingEffort::Medium
                },
                ThinkingConfig::Adaptive {
                    effort: ThinkingEffort::XHigh
                }
            ]
        );
        let effort = ThinkingEffort::XHigh;
        let config = ThinkingConfig::Adaptive { effort };
        assert_eq!(
            serde_json::to_value(&config).unwrap()["effort"],
            effort.as_str()
        );
        let selector = format!("model{}", thinking_suffix_for(&config));
        assert_eq!(resolve_model_thinking(&selector), ("model", config.clone()));
        assert!(!config.is_supported_by("anthropic", Some("both"), ThinkingProtocol::Unknown));
        let mut body = json!({});
        config.apply_openai_protocol(&mut body, ThinkingProtocol::ResponsesReasoning);
        assert_eq!(body, json!({"reasoning":{"effort":effort.as_str()}}));
        let mut body = json!({});
        ThinkingConfig::ModelDefault
            .apply_openai_protocol(&mut body, ThinkingProtocol::ResponsesReasoning);
        assert_eq!(body, json!({}));
    }
    #[test]
    fn auxiliary_reasoning_respects_exact_gateway_effort_inventory() {
        use astra_core::model_wire::thinking::ThinkingProtocol;
        let high_only = vec!["high".to_string()];
        let with_off = vec!["none".to_string(), "high".to_string()];
        let responses = |efforts: &[String]| {
            super::ThinkingConfig::bounded_auxiliary(
                "openai",
                Some("both"),
                ThinkingProtocol::ResponsesReasoning,
                Some(efforts),
            )
        };
        assert_eq!(responses(&with_off), super::ThinkingConfig::Off);
        assert_eq!(responses(&high_only), super::ThinkingConfig::ModelDefault);
        assert_eq!(
            responses(&["none".into(), "low".into()]),
            super::ThinkingConfig::Adaptive {
                effort: super::ThinkingEffort::Low
            }
        );
        assert!(super::ThinkingConfig::Off.is_supported_by(
            "openai",
            Some("both"),
            ThinkingProtocol::ResponsesReasoning
        ));
        assert!(super::ThinkingConfig::Off.is_within_declared_efforts(Some(&with_off)));
        assert!(!super::ThinkingConfig::Off.is_within_declared_efforts(Some(&high_only)));
        assert_eq!(
            super::ThinkingConfig::bounded_auxiliary(
                "openai",
                Some("effort_only"),
                ThinkingProtocol::ResponsesReasoning,
                None,
            ),
            super::ThinkingConfig::ModelDefault
        );
        assert!(
            !super::ThinkingConfig::Adaptive {
                effort: super::ThinkingEffort::Low
            }
            .is_within_declared_efforts(Some(&high_only))
        );
        assert!(
            super::ThinkingConfig::Adaptive {
                effort: super::ThinkingEffort::High
            }
            .is_within_declared_efforts(Some(&high_only))
        );
        assert_eq!(
            super::ThinkingConfig::bounded_auxiliary(
                "openai",
                Some("effort_only"),
                ThinkingProtocol::ReasoningEffort,
                Some(&high_only),
            ),
            super::ThinkingConfig::ModelDefault
        );
        assert_eq!(
            super::ThinkingConfig::bounded_auxiliary(
                "openai",
                Some("effort_only"),
                ThinkingProtocol::ReasoningEffort,
                Some(&["low".to_string(), "high".to_string()]),
            ),
            super::ThinkingConfig::Adaptive {
                effort: super::ThinkingEffort::Low
            }
        );
    }

    #[test]
    fn exact_budget_must_fit_without_adjustment() {
        let thinking = super::ThinkingConfig::Enabled {
            budget_tokens: 8_000,
        };
        assert!(thinking.validate_output_budget(8_000).is_err());
        assert!(thinking.validate_output_budget(8_001).is_ok());
        assert!(thinking.validate_output_budget(4_000).is_err());
        assert!(
            super::ThinkingConfig::Enabled {
                budget_tokens: 1023
            }
            .validate_output_budget(8_000)
            .is_err()
        );
        assert_eq!(
            thinking,
            super::ThinkingConfig::Enabled {
                budget_tokens: 8_000
            }
        );
    }
    use super::*;

    // ─── Bedrock Converse wire format ───────────────────────────────────

    #[test]
    fn bedrock_off_no_fields() {
        let mut body = json!({"messages": [], "inferenceConfig": {"maxTokens": 4096}});
        ThinkingConfig::Off.apply_bedrock(&mut body);
        assert!(body.get("additionalModelRequestFields").is_none());
    }

    #[test]
    fn bedrock_enabled_full_body() {
        let mut body = json!({
            "messages": [{"role": "user", "content": [{"text": "hello"}]}],
            "inferenceConfig": {"maxTokens": 8192, "temperature": 0.7},
            "toolConfig": {"tools": []}
        });
        ThinkingConfig::Enabled {
            budget_tokens: 5000,
        }
        .apply_bedrock(&mut body);

        // Thinking field present
        assert_eq!(
            body["additionalModelRequestFields"]["thinking"],
            json!({"type": "enabled", "budget_tokens": 5000})
        );
        // Temperature removed (incompatible)
        assert!(body["inferenceConfig"].get("temperature").is_none());
        // maxTokens preserved
        assert_eq!(body["inferenceConfig"]["maxTokens"], 8192);
        // Other fields untouched
        assert!(body.get("messages").is_some());
        assert!(body.get("toolConfig").is_some());
    }

    #[test]
    fn bedrock_adaptive_full_body() {
        let mut body = json!({
            "messages": [],
            "inferenceConfig": {"maxTokens": 16000, "temperature": 1.0}
        });
        ThinkingConfig::Adaptive {
            effort: ThinkingEffort::Low,
        }
        .apply_bedrock(&mut body);

        assert_eq!(
            body["additionalModelRequestFields"]["thinking"],
            json!({"type": "adaptive", "display": "summarized"})
        );
        assert_eq!(
            body["additionalModelRequestFields"]["output_config"],
            json!({"effort": "low"})
        );
        assert!(body["inferenceConfig"].get("temperature").is_none());
    }

    // ─── Anthropic Messages wire format ─────────────────────────────────

    #[test]
    fn anthropic_off_no_fields() {
        let mut body =
            json!({"model": "claude-sonnet-4-20250514", "messages": [], "max_tokens": 4096});
        ThinkingConfig::Off.apply_anthropic(&mut body);
        assert!(body.get("thinking").is_none());
    }

    #[test]
    fn anthropic_enabled_full_body() {
        let mut body = json!({
            "model": "claude-sonnet-4-20250514",
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 8192,
            "temperature": 0.5,
            "stream": true
        });
        ThinkingConfig::Enabled {
            budget_tokens: 4000,
        }
        .apply_anthropic(&mut body);

        assert_eq!(
            body["thinking"],
            json!({"type": "enabled", "budget_tokens": 4000})
        );
        // Temperature removed
        assert!(body.get("temperature").is_none());
        // Other fields preserved
        assert_eq!(body["model"], "claude-sonnet-4-20250514");
        assert_eq!(body["max_tokens"], 8192);
        assert_eq!(body["stream"], true);
    }

    #[test]
    fn anthropic_adaptive_full_body() {
        let mut body = json!({
            "model": "claude-opus-4-6",
            "messages": [],
            "max_tokens": 16000,
            "temperature": 1.0
        });
        ThinkingConfig::Adaptive {
            effort: ThinkingEffort::Medium,
        }
        .apply_anthropic(&mut body);

        assert_eq!(
            body["thinking"],
            json!({"type": "adaptive", "display": "summarized"})
        );
        assert_eq!(body["output_config"], json!({"effort": "medium"}));
        assert!(body.get("temperature").is_none());
    }

    // ─── OpenAI-compatible wire format ──────────────────────────────────

    #[test]
    fn openai_off_no_fields() {
        let mut body = json!({"model": "gpt-4", "messages": []});
        ThinkingConfig::Off.apply_openai(&mut body);
        assert!(body.get("reasoning_effort").is_none());
    }

    #[test]
    fn openai_enabled_noop() {
        let mut body = json!({"model": "gpt-4", "messages": [], "temperature": 0.7});
        ThinkingConfig::Enabled {
            budget_tokens: 5000,
        }
        .apply_openai(&mut body);
        // No reasoning_effort added, temperature untouched
        assert!(body.get("reasoning_effort").is_none());
        assert_eq!(body["temperature"], 0.7);
    }

    #[test]
    fn openai_adaptive_sets_reasoning_effort() {
        let mut body = json!({"model": "o3", "messages": []});
        ThinkingConfig::Adaptive {
            effort: ThinkingEffort::Medium,
        }
        .apply_openai(&mut body);
        assert_eq!(body["reasoning_effort"], "medium");
    }

    // ─── Serde round-trip ───────────────────────────────────────────────

    #[test]
    fn serde_roundtrip() {
        let configs = vec![
            ThinkingConfig::ModelDefault,
            ThinkingConfig::Off,
            ThinkingConfig::On {},
            ThinkingConfig::Enabled {
                budget_tokens: 8192,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
        ];
        for cfg in configs {
            let v = cfg.to_payload_value();
            let restored = ThinkingConfig::from_payload_value(&v).unwrap();
            assert_eq!(cfg, restored);
        }
    }

    // ─── Model inference ────────────────────────────────────────────────

    #[test]
    fn picker_only_offers_exact_controls_from_the_admitted_protocol() {
        use astra_core::model_wire::thinking::ThinkingProtocol;
        let effort = vec![
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High,
            },
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Max,
            },
        ];
        let mut native = vec![ThinkingConfig::Off];
        native.extend(effort.clone());
        for (provider, capability, protocol, expected) in [
            (
                "openai",
                Some("both"),
                ThinkingProtocol::EnableThinking,
                vec![ThinkingConfig::Off, ThinkingConfig::On {}],
            ),
            (
                "openai",
                Some("both"),
                ThinkingProtocol::Moonshot,
                vec![ThinkingConfig::Off, ThinkingConfig::On {}],
            ),
            (
                "openai",
                Some("both"),
                ThinkingProtocol::ReasoningEffort,
                effort.clone(),
            ),
            (
                "openai",
                Some("effort_only"),
                ThinkingProtocol::ReasoningEffort,
                effort,
            ),
            (
                "anthropic",
                Some("both"),
                ThinkingProtocol::Unknown,
                native.clone(),
            ),
            ("bedrock", Some("both"), ThinkingProtocol::Unknown, native),
            ("openai", Some("both"), ThinkingProtocol::Unknown, vec![]),
            (
                "openai",
                Some("native_only"),
                ThinkingProtocol::ReasoningEffort,
                vec![],
            ),
            (
                "openai",
                Some("none"),
                ThinkingProtocol::ReasoningEffort,
                vec![],
            ),
            ("openai", None, ThinkingProtocol::ReasoningEffort, vec![]),
        ] {
            let options = thinking_options(Some(provider), capability, protocol, None);
            assert_eq!(
                options
                    .into_iter()
                    .map(|option| option.config)
                    .collect::<Vec<_>>(),
                expected,
                "provider={provider} capability={capability:?} protocol={protocol:?}"
            );
        }
    }

    #[test]
    fn resolve_model_with_thinking_suffix() {
        let (name, cfg) = resolve_model_thinking("us.anthropic.claude-opus-4-6-v1(thinking)");
        assert_eq!(name, "us.anthropic.claude-opus-4-6-v1");
        assert_eq!(
            cfg,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High
            }
        );
    }

    #[test]
    fn resolve_model_with_budget_suffix() {
        let (name, cfg) = resolve_model_thinking("qwen-plus(thinking:budget:8000)");
        assert_eq!(name, "qwen-plus");
        assert_eq!(
            cfg,
            ThinkingConfig::Enabled {
                budget_tokens: 8_000
            }
        );

        // A bare "(thinking:budget)" is not a valid encoding — treated as no
        // recognized suffix, returning the input untouched as Off.
        let (name2, cfg2) = resolve_model_thinking("qwen-plus(thinking:budget)");
        assert_eq!(name2, "qwen-plus(thinking:budget)");
        assert_eq!(cfg2, ThinkingConfig::Off);

        // Non-numeric budget payload is also rejected.
        let (name3, cfg3) = resolve_model_thinking("qwen-plus(thinking:budget:abc)");
        assert_eq!(name3, "qwen-plus(thinking:budget:abc)");
        assert_eq!(cfg3, ThinkingConfig::Off);
    }

    #[test]
    fn resolve_model_without_suffix() {
        let (name, cfg) = resolve_model_thinking("us.anthropic.claude-opus-4-6-v1");
        assert_eq!(name, "us.anthropic.claude-opus-4-6-v1");
        assert_eq!(cfg, ThinkingConfig::Off);
    }

    #[test]
    fn request_parser_treats_an_unsuffixed_model_as_provider_default() {
        let (name, cfg) = resolve_model_thinking_request("us.anthropic.claude-opus-4-6-v1");
        assert_eq!(name, "us.anthropic.claude-opus-4-6-v1");
        assert_eq!(cfg, ThinkingConfig::ModelDefault);

        let (name, cfg) = resolve_model_thinking_request("some-model(thinking:high)");
        assert_eq!(name, "some-model");
        assert_eq!(
            cfg,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High
            }
        );
    }

    #[test]
    fn resolve_model_with_explicit_effort_suffix() {
        let (name, cfg) = resolve_model_thinking("some-model(thinking:low)");
        assert_eq!(name, "some-model");
        assert_eq!(
            cfg,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low
            }
        );

        let (name, cfg) = resolve_model_thinking("some-model(thinking:high)");
        assert_eq!(name, "some-model");
        assert_eq!(
            cfg,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High
            }
        );
    }

    #[test]
    fn suffix_roundtrip_budget() {
        // Round-trip: Enabled{N} → suffix carries N → parse restores N exactly.
        for budget in [1_000u32, 10_000, 16_000, 64_000] {
            let cfg = ThinkingConfig::Enabled {
                budget_tokens: budget,
            };
            let suffix = thinking_suffix_for(&cfg);
            assert_eq!(suffix, format!("(thinking:budget:{budget})"));
            let (_, resolved) = resolve_model_thinking(&format!("model{suffix}"));
            assert_eq!(
                resolved, cfg,
                "round-trip failed for budget_tokens={budget}"
            );
        }
    }

    #[test]
    fn suffix_roundtrip_off() {
        let suffix = thinking_suffix_for(&ThinkingConfig::Off);
        assert_eq!(suffix, "(thinking:off)");
        let selector = format!("some-model{suffix}");
        let (name, cfg) = resolve_model_thinking(&selector);
        assert_eq!(name, "some-model");
        assert_eq!(cfg, ThinkingConfig::Off);
        assert_eq!(
            resolve_model_thinking_request(&selector).1,
            ThinkingConfig::Off
        );
        assert_eq!(
            resolve_model_thinking_request("some-model").1,
            ThinkingConfig::ModelDefault
        );
    }

    #[test]
    fn binary_on_preserves_exact_wire_and_rejects_effort() {
        use astra_core::model_wire::thinking::ThinkingProtocol;
        for protocol in [ThinkingProtocol::EnableThinking, ThinkingProtocol::Moonshot] {
            let options = thinking_options(Some("openai"), Some("both"), protocol, None);
            assert_eq!(
                options
                    .iter()
                    .map(|option| option.config.clone())
                    .collect::<Vec<_>>(),
                vec![ThinkingConfig::Off, ThinkingConfig::On {}]
            );
            assert!(
                !ThinkingConfig::Adaptive {
                    effort: ThinkingEffort::High
                }
                .is_supported_by("openai", Some("both"), protocol)
            );
            let mut body = json!({"enable_thinking": false, "reasoning_effort": "high", "thinking": {"type": "disabled"}});
            ThinkingConfig::On {}.apply_openai_protocol(&mut body, protocol);
            assert!(body.get("reasoning_effort").is_none());
            if protocol == ThinkingProtocol::EnableThinking {
                assert_eq!(body["enable_thinking"], true);
            } else {
                assert_eq!(body["thinking"]["type"], "enabled");
            }
        }
        let selector = format!(
            "renamed-model{}",
            thinking_suffix_for(&ThinkingConfig::On {})
        );
        assert_eq!(
            resolve_model_thinking_request(&selector).1,
            ThinkingConfig::On {}
        );
        assert!(
            ThinkingConfig::from_payload_value(&json!({"mode": "on", "effort": "high"})).is_err()
        );
    }

    #[test]
    fn suffix_roundtrip_adaptive() {
        for effort in [
            ThinkingEffort::Low,
            ThinkingEffort::Medium,
            ThinkingEffort::High,
            ThinkingEffort::Max,
        ] {
            let cfg = ThinkingConfig::Adaptive { effort };
            let suffix = thinking_suffix_for(&cfg);
            let (_, resolved) = resolve_model_thinking(&format!("model{suffix}"));
            assert_eq!(resolved, cfg, "roundtrip failed for effort {effort:?}");
        }
    }

    #[test]
    fn no_model_without_suffix_gets_thinking() {
        for name in [
            "qwen-plus",
            "us.anthropic.claude-sonnet-4-6",
            "gpt-5",
            "glm-5.1",
        ] {
            let (_, cfg) = resolve_model_thinking(name);
            assert_eq!(
                cfg,
                ThinkingConfig::Off,
                "{name} without suffix should be Off"
            );
        }
    }

    // === TDD fix tests ===

    /// Adaptive models expect the effort outside the `thinking` object.
    #[test]
    fn bedrock_adaptive_high_uses_output_config_effort() {
        let cfg = ThinkingConfig::Adaptive {
            effort: ThinkingEffort::High,
        };
        let mut body = json!({ "inferenceConfig": { "temperature": 0.5 } });
        cfg.apply_bedrock(&mut body);
        assert_eq!(
            body["additionalModelRequestFields"]["thinking"],
            json!({"type": "adaptive", "display": "summarized"})
        );
        assert_eq!(
            body["additionalModelRequestFields"]["output_config"],
            json!({"effort": "high"})
        );
    }

    /// Anthropic Messages rejects `thinking.adaptive.effort`; effort belongs in
    /// `output_config.effort`.
    #[test]
    fn anthropic_adaptive_high_uses_output_config_effort() {
        let cfg = ThinkingConfig::Adaptive {
            effort: ThinkingEffort::High,
        };
        let mut body = json!({ "temperature": 0.5 });
        cfg.apply_anthropic(&mut body);
        assert_eq!(
            body["thinking"],
            json!({"type": "adaptive", "display": "summarized"})
        );
        assert_eq!(body["output_config"], json!({"effort": "high"}));
    }

    #[test]
    fn from_payload_value_rejects_removed_bare_budget_shape() {
        let retired = json!({ "budget_tokens": 8000 });
        assert!(ThinkingConfig::from_payload_value(&retired).is_err());
    }

    #[test]
    fn from_payload_value_new_format_still_works() {
        let new = json!({ "mode": "enabled", "budget_tokens": 12000 });
        let cfg = ThinkingConfig::from_payload_value(&new).unwrap();
        assert_eq!(
            cfg,
            ThinkingConfig::Enabled {
                budget_tokens: 12000
            }
        );
    }

    #[test]
    fn from_payload_value_unknown_shape_is_rejected() {
        let garbage = json!({ "foo": "bar" });
        assert!(ThinkingConfig::from_payload_value(&garbage).is_err());
    }

    // ─── apply_openai_suppression ──────────────────────────────────────

    #[test]
    fn apply_openai_suppression_behavior() {
        // Dashscope provider sets enable_thinking=false
        let mut body = json!({"model": "qwen3.5-flash", "messages": []});
        ThinkingConfig::Off.apply_openai_suppression(&mut body, "dashscope", "");
        assert_eq!(body["enable_thinking"], false);
        // Dashscope base_url also triggers
        let mut body = json!({"model": "qwen-plus", "messages": []});
        ThinkingConfig::Off.apply_openai_suppression(
            &mut body,
            "openai",
            "https://dashscope.aliyuncs.com/compatible-mode/v1",
        );
        assert_eq!(body["enable_thinking"], false);
        // Generic provider + Off is noop
        let mut body = json!({"model": "gpt-4o", "messages": []});
        ThinkingConfig::Off.apply_openai_suppression(
            &mut body,
            "openai",
            "https://api.openai.com/v1",
        );
        assert!(body.get("enable_thinking").is_none());
        // DeepSeek V4 uses a typed thinking object rather than the DashScope
        // boolean flag. Endpoint protocol selects the wire shape.
        let mut body = json!({"model": "deepseek-v4-flash", "messages": []});
        ThinkingConfig::Off.apply_openai_suppression(
            &mut body,
            "openai",
            "https://api.deepseek.com",
        );
        assert_eq!(body["thinking"]["type"], "disabled");
        let mut body = json!({"model": "deepseek-v4-flash", "messages": []});
        ThinkingConfig::Off.apply_openai_suppression(&mut body, "deepseek", "");
        assert_eq!(body["thinking"]["type"], "disabled");
        // Enabled thinking is noop (don't suppress)
        let mut body = json!({"model": "qwen3.5-flash", "messages": []});
        ThinkingConfig::Enabled {
            budget_tokens: 8000,
        }
        .apply_openai_suppression(&mut body, "dashscope", "");
        assert!(body.get("enable_thinking").is_none());
    }

    // ─── strip_think_tags ──────────────────────────────────────────────

    #[test]
    fn strip_think_tags_behavior() {
        assert_eq!(
            strip_think_tags("before\n<think>\nreasoning here\n</think>\nafter"),
            "before\n\nafter"
        );
        assert_eq!(strip_think_tags("just normal text"), "just normal text");
        assert_eq!(
            strip_think_tags("prefix<think>reasoning without end"),
            "prefix"
        );
        assert_eq!(
            strip_think_tags("a<think>x</think>b<think>y</think>c"),
            "abc"
        );
    }

    // ─── provider_may_think_natively ───────────────────────────────────

    #[test]
    fn dashscope_provider_may_think() {
        assert!(provider_may_think_natively("dashscope"));
        assert!(provider_may_think_natively("aliyun"));
        assert!(provider_may_think_natively("alibaba-cloud"));
    }

    #[test]
    fn generic_provider_does_not_think() {
        assert!(!provider_may_think_natively("openai"));
        assert!(!provider_may_think_natively("bedrock"));
        assert!(!provider_may_think_natively("deepseek"));
    }

    // ─── needs_dashscope_thinking_flag ─────────────────────────────────

    #[test]
    fn provider_thinking_and_dashscope_detection() {
        // Think natively
        assert!(provider_may_think_natively("dashscope"));
        assert!(!provider_may_think_natively("openai"));
        assert!(!provider_may_think_natively("bedrock"));
        assert!(!provider_may_think_natively("deepseek"));
        // Dashscope thinking flag detection
        assert!(needs_dashscope_thinking_flag("dashscope", ""));
        assert!(needs_dashscope_thinking_flag(
            "openai",
            "https://dashscope.aliyuncs.com/compatible-mode/v1"
        ));
        assert!(!needs_dashscope_thinking_flag(
            "openai",
            "https://api.openai.com/v1"
        ));
        assert!(!needs_dashscope_thinking_flag(
            "openai",
            "https://api.deepseek.com"
        ));
    }

    #[test]
    fn dashscope_detected_by_base_url() {
        assert!(needs_dashscope_thinking_flag(
            "openai",
            "https://dashscope.aliyuncs.com/compatible-mode/v1"
        ));
    }

    #[test]
    fn not_dashscope_for_generic_openai() {
        assert!(!needs_dashscope_thinking_flag(
            "openai",
            "https://api.openai.com/v1"
        ));
    }

    #[test]
    fn not_dashscope_for_deepseek() {
        assert!(!needs_dashscope_thinking_flag(
            "openai",
            "https://api.deepseek.com"
        ));
    }

    #[test]
    fn openai_thinking_control_is_endpoint_protocol_scoped() {
        assert_eq!(
            openai_thinking_control("openai", "https://api.deepseek.com/v1"),
            OpenAiThinkingControl::ThinkingObject
        );
        assert_eq!(
            openai_thinking_control(
                "openai",
                "https://dashscope.aliyuncs.com/compatible-mode/v1"
            ),
            OpenAiThinkingControl::EnableThinkingFlag
        );
        assert_eq!(
            openai_thinking_control("openai", "https://openai.example.com/v1"),
            OpenAiThinkingControl::None
        );
        assert_eq!(
            openai_thinking_control("deepseek", ""),
            OpenAiThinkingControl::ThinkingObject
        );
        // An unrelated proxy hostname must not opt a route into a provider
        // extension field.
        assert_eq!(
            openai_thinking_control("openai", "https://deepseek-proxy.example.com/v1"),
            OpenAiThinkingControl::None
        );
    }
}

#[cfg(test)]
mod fork_capture_thinking_slice_tests {
    #[test]
    fn glm_captured_reasoning_survives_fork_with_current_thinking_off() {
        let capture =
            super::fork_capture_thinking_slice(&super::ThinkingConfig::Off, "openai", "glm-5.3")
                .unwrap();
        assert!(capture.enabled);
        assert_eq!(capture.kind, "native");
        assert_eq!(capture.budget_tokens, 0);
    }

    use super::*;

    #[test]
    fn off_mode_returns_none_for_non_replay_model() {
        let result = fork_capture_thinking_slice(&ThinkingConfig::Off, "openai", "gpt-4");
        assert!(result.is_none());
    }

    #[test]
    fn off_mode_returns_slice_for_replay_model() {
        let result =
            fork_capture_thinking_slice(&ThinkingConfig::Off, "deepseek", "deepseek-reasoner");
        assert!(result.is_some());
        let slice = result.unwrap();
        assert!(slice.enabled);
        assert_eq!(slice.budget_tokens, 0);
        assert_eq!(slice.kind, "native");
    }

    #[test]
    fn enabled_mode_returns_slice_with_budget() {
        let result = fork_capture_thinking_slice(
            &ThinkingConfig::Enabled {
                budget_tokens: 10000,
            },
            "openai",
            "gpt-4",
        );
        assert!(result.is_some());
        let slice = result.unwrap();
        assert!(slice.enabled);
        assert_eq!(slice.budget_tokens, 10000);
        assert_eq!(slice.kind, "enabled");
    }

    #[test]
    fn adaptive_mode_returns_slice_with_effort_in_kind() {
        let result = fork_capture_thinking_slice(
            &ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High,
            },
            "anthropic",
            "claude-3-5-sonnet",
        );
        let slice = result.expect("adaptive must capture a slice");
        assert!(slice.enabled);
        assert_eq!(slice.budget_tokens, 0);
        assert_eq!(
            slice.kind, "adaptive:high",
            "effort level participates in cache identity",
        );
    }

    #[test]
    fn adaptive_effort_levels_produce_distinct_slices() {
        // Cache-correctness invariant: two parents that differ only in
        // adaptive effort must NOT collapse to the same ThinkingConfigSlice
        // (and therefore the same ForkPrefix::identity_hash). Without this,
        // a Low-effort parent's cache entry would be reused by a Max-effort
        // child, producing a wire mismatch on the next round.
        let low = fork_capture_thinking_slice(
            &ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Low,
            },
            "anthropic",
            "claude-3-5-sonnet",
        )
        .unwrap();
        let max = fork_capture_thinking_slice(
            &ThinkingConfig::Adaptive {
                effort: ThinkingEffort::Max,
            },
            "anthropic",
            "claude-3-5-sonnet",
        )
        .unwrap();
        assert_ne!(low, max, "adaptive effort must influence the slice");
    }

    #[test]
    fn enabled_mode_works_for_replay_model() {
        let result = fork_capture_thinking_slice(
            &ThinkingConfig::Enabled {
                budget_tokens: 5000,
            },
            "deepseek",
            "deepseek-reasoner",
        );
        assert!(result.is_some());
        let slice = result.unwrap();
        assert!(slice.enabled);
        assert_eq!(slice.budget_tokens, 5000);
        assert_eq!(slice.kind, "enabled");
    }

    #[test]
    fn model_default_preserves_existing_wire_controls() {
        let mut body = json!({"reasoning_effort":"high","enable_thinking":true});
        ThinkingConfig::ModelDefault.apply_openai_protocol(
            &mut body,
            astra_core::model_wire::thinking::ThinkingProtocol::ReasoningEffort,
        );
        assert_eq!(body["reasoning_effort"], "high");
        assert_eq!(body["enable_thinking"], true);
    }
}
